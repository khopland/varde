package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link TopicRef} registration via {@link VardeConfigurer} and {@link VardeScheduled} methods on beans. */
@SpringBootTest(classes = VardeMethodHandlersTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeMethodHandlersTest {

    record Signup(String email) {}

    static final TopicRef<Signup> WELCOME = TopicRef.of("ref-welcome", Signup.class);
    static final TopicRef<String> AUDIT = TopicRef.of("ref-audit", String.class);

    static class Inbox {
        final List<String> sent = new CopyOnWriteArrayList<>();
        final List<String> audited = new CopyOnWriteArrayList<>();
        final AtomicInteger digests = new AtomicInteger();
    }

    static class ScheduledJobs {
        private final Inbox inbox;

        ScheduledJobs(Inbox inbox) {
            this.inbox = inbox;
        }

        @VardeScheduled(name = "method-digest", fixedRate = "${digest.rate:1h}")
        public void digest() {
            inbox.digests.incrementAndGet();
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired VardeScheduler scheduler;
    @Autowired Inbox inbox;

    @Test
    void topicRefHandlesAndPushesToAnotherTopicRefEndToEnd() {
        varde.push(WELCOME, "user-1", new Signup("a@example.com"));
        tester.drain(WELCOME);
        tester.drain(AUDIT);

        VardeAssertions.assertThat(tester).task(WELCOME, "user-1").succeeded();
        VardeAssertions.assertThat(tester).task(AUDIT, "user-1").succeededWithDetail("audited");
        assertThat(inbox.sent).containsExactly("a@example.com");
        assertThat(inbox.audited).containsExactly("user-1=welcomed:a@example.com");
    }

    @Test
    void aScheduledMethodRunsOnItsScheduleOnItsOwnTopic() {
        assertThat(scheduler.find("method-digest")).isPresent();
        int before = inbox.digests.get();

        tester.advanceClock(Duration.ofHours(2));
        tester.drain("scheduled.method-digest");

        assertThat(inbox.digests.get()).isGreaterThan(before);
    }

    @Test
    void aScheduledMethodThatCantBeAHandlerFailsTheStart() {
        VardeMethodHandlers handlers = new VardeMethodHandlers();
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new WrongPayload(), "wrong"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("VRD-E304")
            .hasMessageContaining("java.lang.Integer");
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new NoSchedule(), "none"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("NoSchedule.tick needs either cron or fixedRate");
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new WrongReturn(), "returns"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("returns String");
    }

    static class WrongPayload {
        @VardeScheduled(fixedRate = "1h")
        public void tick(Integer payload) {}
    }

    static class NoSchedule {
        @VardeScheduled
        public void tick() {}
    }

    static class WrongReturn {
        @VardeScheduled(fixedRate = "1h")
        public String tick() {
            return "";
        }
    }

    @SpringBootApplication
    static class App {
        @Bean
        Inbox inbox() {
            return new Inbox();
        }

        @Bean
        ScheduledJobs scheduledJobs(Inbox inbox) {
            return new ScheduledJobs(inbox);
        }

        @Bean
        VardeConfigurer topics(Inbox inbox) {
            return varde -> varde
                .topic(WELCOME, opts -> opts.ordering(Ordering.SINGULAR), task -> {
                    inbox.sent.add(task.payload().email());
                    task.push(AUDIT, task.identifier(), "welcomed:" + task.payload().email());
                    return Decision.success();
                })
                .topic(AUDIT, task -> {
                    inbox.audited.add(task.identifier() + "=" + task.payload());
                    return Decision.success("audited");
                });
        }
    }
}
