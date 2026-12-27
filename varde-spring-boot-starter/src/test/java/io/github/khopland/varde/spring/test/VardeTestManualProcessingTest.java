package io.github.khopland.varde.spring.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code @VardeTest(processing = MANUAL)}: tasks only run when the test drains a topic. */
@SpringBootTest(classes = VardeTestManualProcessingTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class VardeTestManualProcessingTest {

    static final List<String> HANDLED = new CopyOnWriteArrayList<>();

    private abstract static class FastHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> FIRST = TopicRef.of("vt-manual-first", String.class);
    static final TopicRef<String> SECOND = TopicRef.of("vt-manual-second", String.class);

    static class FirstHandler extends FastHandler {
        @Override
        public TopicRef<String> topic() {
            return FIRST;
        }

        @Override
        public Decision handle(Task<String> task) {
            HANDLED.add("first:" + task.payload());
            task.push(SECOND, task.identifier(), task.payload());
            return Decision.success();
        }
    }

    static class SecondHandler extends FastHandler {
        @Override
        public TopicRef<String> topic() {
            return SECOND;
        }

        @Override
        public Decision handle(Task<String> task) {
            HANDLED.add("second:" + task.payload());
            return Decision.success();
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;

    @BeforeEach
    void clear() {
        HANDLED.clear();
    }

    @Test
    @Order(1)
    void tasksOnlyRunWhileTheirTopicIsDrained() throws Exception {
        assertThat(tester.isManualProcessing()).isTrue();
        varde.push(TaskDraft.of(FIRST, "a", "a"));

        // Workers are polling every 20 ms and were woken by the push, yet nothing is claimed
        Thread.sleep(300);
        assertThat(HANDLED).isEmpty();
        VardeAssertions.assertThat(tester).topic(FIRST).hasReady(1);

        tester.drain(FIRST);
        assertThat(HANDLED).containsExactly("first:a");

        // The downstream push stays queued after drain returns: no race with the second worker
        Thread.sleep(300);
        VardeAssertions.assertThat(tester).topic(SECOND)
            .hasReady(1)
            .hasNoActive()
            .hasNoDeadLetters()
            .wasPushed(1);

        tester.drain(SECOND);
        assertThat(HANDLED).containsExactly("first:a", "second:a");
    }

    @Test
    @Order(2)
    void manualModeSurvivesResetAndClaimOnlyHolds() throws Exception {
        assertThat(tester.isManualProcessing()).isTrue();
        try (VardeTester.Hold _ = tester.claimOnly(FIRST)) {
            varde.push(TaskDraft.of(FIRST, "b", "b"));
            tester.awaitIdle();
            assertThat(HANDLED).containsExactly("first:b");
        }
        // Closing the hold returns to "hold everything", not to free-running workers
        Thread.sleep(300);
        assertThat(HANDLED).containsExactly("first:b");
        VardeAssertions.assertThat(tester).topic(SECOND).hasReady(1);
    }

    @SpringBootApplication
    static class App {

        @Bean
        FirstHandler firstHandler() {
            return new FirstHandler();
        }

        @Bean
        SecondHandler secondHandler() {
            return new SecondHandler();
        }
    }
}
