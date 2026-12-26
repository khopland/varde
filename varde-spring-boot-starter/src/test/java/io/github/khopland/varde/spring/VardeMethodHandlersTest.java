package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.junit.VardeAssertions;
import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.spring.test.VardeTest;

import org.junit.jupiter.api.Test;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link VardeTask} and {@link VardeScheduled} methods on beans. */
@SpringBootTest(classes = VardeMethodHandlersTest.App.class)
@VardeTest(processing = VardeTest.Processing.MANUAL)
class VardeMethodHandlersTest {

    record Signup(String email) {}

    @VardeName("method-welcome")
    interface SendWelcome extends TopicSpec<Signup> {}

    @VardeName("method-audit")
    interface Audit extends TopicSpec<String> {}

    @VardeName("method-fails")
    interface Fails extends TopicSpec<String> {}

    /** What the handlers did, apart from the handlers, whose bean is a proxy because of {@code @Transactional}. */
    static class Inbox {
        final List<String> sent = new CopyOnWriteArrayList<>();
        final List<String> audited = new CopyOnWriteArrayList<>();
        final List<Boolean> inTransaction = new CopyOnWriteArrayList<>();
        final AtomicInteger digests = new AtomicInteger();
    }

    static class Emails {
        private final Inbox emails;

        Emails(Inbox emails) {
            this.emails = emails;
        }

        @VardeTask(SendWelcome.class)
        @Transactional
        public void sendWelcome(Signup signup) {
            emails.inTransaction.add(TransactionSynchronizationManager.isActualTransactionActive());
            emails.sent.add(signup.email());
        }

        @VardeTask(Audit.class)
        public Decision audit(Task<String> task, String payload) {
            emails.audited.add(task.identifier() + "=" + payload);
            return Decision.success("audited");
        }

        @VardeTask(Fails.class)
        public void fails(String payload) throws Exception {
            throw new java.io.IOException("mail server down for " + payload);
        }

        @VardeScheduled(name = "method-digest", fixedRate = "${digest.rate:1h}")
        public void digest() {
            emails.digests.incrementAndGet();
        }
    }

    @Autowired Varde varde;
    @Autowired VardeTester tester;
    @Autowired VardeScheduler scheduler;
    @Autowired Inbox emails;

    @Test
    void aTaskMethodGetsThePayloadThroughTheBeansProxy() {
        varde.push(SendWelcome.class, "user-1", new Signup("a@example.com"));
        tester.drain(SendWelcome.class);

        VardeAssertions.assertThat(tester).task(SendWelcome.class, "user-1").succeeded();
        assertThat(emails.sent).containsExactly("a@example.com");
        assertThat(emails.inTransaction).containsExactly(true);
    }

    @Test
    void aTaskMethodMayTakeTheTaskAndReturnADecision() {
        varde.push(Audit.class, "a-1", "hello");
        tester.drain(Audit.class);

        VardeAssertions.assertThat(tester).task(Audit.class, "a-1").succeededWithDetail("audited");
        assertThat(emails.audited).containsExactly("a-1=hello");
    }

    @Test
    void whatATaskMethodThrowsFailsTheTask() {
        varde.push(Fails.class, "f-1", "x");
        tester.drain(Fails.class);

        VardeAssertions.assertThat(tester)
            .task(Fails.class, "f-1")
            .deadLettered()
            .withError(java.io.IOException.class, "mail server down for x");
    }

    @Test
    void aScheduledMethodRunsOnItsScheduleOnItsOwnTopic() {
        assertThat(scheduler.find("method-digest")).isPresent();
        int before = emails.digests.get();

        tester.advanceClock(Duration.ofHours(2));
        tester.drain("scheduled.method-digest");

        assertThat(emails.digests.get()).isGreaterThan(before);
    }

    @Test
    void aMethodThatCantBeAHandlerFailsTheStart() {
        VardeMethodHandlers handlers = new VardeMethodHandlers();
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new WrongPayload(), "wrong"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("VRD-E304")
            .hasMessageContaining("java.lang.Integer")
            .hasMessageContaining("java.lang.String");
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new NoSchedule(), "none"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("NoSchedule.tick needs either cron or fixedRate");
        assertThatThrownBy(() -> handlers.postProcessAfterInitialization(new WrongReturn(), "returns"))
            .isInstanceOf(VardeSetupException.class)
            .hasMessageContaining("returns String");
    }

    @Test
    void aNativeImageCanReadThePayloadsOfTaskMethods() {
        RuntimeHints hints = new RuntimeHints();
        HandlerHints.register(hints, HandlerHints.taskMethodPayloads(Emails.class));
        assertThat(RuntimeHintsPredicates.reflection().onType(Signup.class)).accepts(hints);
    }

    static class WrongPayload {
        @VardeTask(Audit.class)
        public void handle(Integer payload) {}
    }

    static class NoSchedule {
        @VardeScheduled
        public void tick() {}
    }

    static class WrongReturn {
        @VardeTask(Audit.class)
        public String handle() {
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
        Emails emails(Inbox inbox) {
            return new Emails(inbox);
        }
    }
}
