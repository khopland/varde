package io.github.khopland.varde.spring.test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.spring.VardeConfigurer;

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

    static final TopicRef<String> FIRST = TopicRef.of("vt-manual-first", String.class);
    static final TopicRef<String> SECOND = TopicRef.of("vt-manual-second", String.class);
    static final List<String> HANDLED = new CopyOnWriteArrayList<>();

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
        assertThat(varde.admin().stats(FIRST).ready()).isEqualTo(1);

        tester.drain(FIRST);
        assertThat(HANDLED).containsExactly("first:a");

        // The downstream push stays queued after drain returns: no race with the SECOND worker
        Thread.sleep(300);
        assertThat(varde.admin().stats(SECOND)).isEqualTo(new VardeAdmin.TopicStats(1, 0, 0, 0));
        tester.assertPushed(SECOND, 1);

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
        assertThat(varde.admin().stats(SECOND).ready()).isEqualTo(1);
    }

    @SpringBootApplication
    static class App {

        @Bean
        VardeConfigurer topics() {
            TopicOptions fast = TopicOptions.builder().concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20)).build();
            return builder -> builder
                .topic(FIRST, fast, task -> {
                    HANDLED.add("first:" + task.payload());
                    task.push(SECOND, task.identifier(), task.payload());
                    return Decision.success();
                })
                .topic(SECOND, fast, task -> {
                    HANDLED.add("second:" + task.payload());
                    return Decision.success();
                });
        }
    }
}
