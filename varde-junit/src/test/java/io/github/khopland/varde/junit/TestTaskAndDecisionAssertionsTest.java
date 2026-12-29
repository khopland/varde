package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;

import org.junit.jupiter.api.Test;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestTaskAndDecisionAssertionsTest {

    static final TopicRef<String> SOURCE_TOPIC = TopicRef.of("source", String.class);

    static final TopicRef<String> DOWNSTREAM_TOPIC = TopicRef.of("downstream", String.class);

    @Test
    void assertsOnTestTaskInteractions() {
        Instant t0 = Instant.parse("2026-01-01T12:00:00Z");
        TestTask<String> task = TestTask.of(SOURCE_TOPIC, "id-1", "hello")
            .withClock(InstantSource.fixed(t0))
            .withDeadline(t0.plusSeconds(30));

        assertThat(task)
            .stagedNoPushes()
            .stagedNoPushes(DOWNSTREAM_TOPIC)
            .registeredNoCommitHooks()
            .hasNoSavedCursor();

        task.push(TaskDraft.of(DOWNSTREAM_TOPIC, "child-1", "world"));
        task.onCommit(_ -> {});
        task.saveCursor("page-2");
        task.reportProgress(50, "halfway");
        task.recordOutcomeStep("validate");
        task.extendDeadline(Duration.ofMinutes(5));

        assertThat(task)
            .stagedPush(DOWNSTREAM_TOPIC, "child-1")
            .stagedPush(DOWNSTREAM_TOPIC, "child-1", "world")
            .stagedPush("downstream", "child-1")
            .registeredCommitHooks(1)
            .savedCursor("page-2")
            .reportedProgress(50)
            .reportedProgress(50, "halfway")
            .recordedOutcomeStep("validate")
            .deadlineAfter(t0.plus(Duration.ofMinutes(4)));

        assertThat(task).stagedPushes(DOWNSTREAM_TOPIC).hasSize(1);

        assertThatThrownBy(() -> assertThat(task).stagedPush(DOWNSTREAM_TOPIC, "missing", "x"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("downstream/child-1(world)");
    }

    /** As in the engine, which would never run it. */
    @Test
    void aHookCantRegisterAnother() {
        TestTask<String> task = TestTask.of("t-1", "x");
        task.onCommit(_ -> task.onCommit(_ -> {}));
        Connection unused = (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[] {Connection.class},
            (_, _, _) -> null);

        assertThatThrownBy(() -> task.runCommitHooks(unused)).isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("onCommit");
    }

    @Test
    void requirePayloadReturnsPayloadOrThrowsWithIdAndTopic() {
        TestTask<String> present = TestTask.of(SOURCE_TOPIC, "id-1", "hello").withId(7L);
        org.assertj.core.api.Assertions.assertThat(present.requirePayload()).isEqualTo("hello");

        TestTask<String> missing = TestTask.of(SOURCE_TOPIC, "id-2", null).withId(99L);
        assertThatThrownBy(missing::requirePayload)
            .isInstanceOf(IllegalStateException.class)
            .hasMessage("Task 99 on topic 'source' has no payload");
    }

    @Test
    void assertsOnAllDecisionVariants() {
        assertThat(Decision.success()).isSuccess();
        assertThat(Decision.success("ok")).isSuccess().isSuccessWithDetail("ok");
        assertThat(Decision.filtered("skip")).isFiltered().isFilteredWithReason("skip");
        assertThat(Decision.retry(new IllegalStateException("tmp")))
            .isRetry()
            .isCountedRetry()
            .isRetryWithCause(IllegalStateException.class)
            .isRetryWithCause(IllegalStateException.class, "tmp");
        assertThat(Decision.retryAfter(Duration.ofSeconds(5), new RuntimeException("slow")))
            .isRetry()
            .isRetryAfter(Duration.ofSeconds(5));
        assertThat(Decision.retryUncounted(new RuntimeException("busy")))
            .isRetry()
            .isUncountedRetry();
        assertThat(Decision.deadLetter(new IllegalArgumentException("bad")))
            .isDeadLetter()
            .isDeadLetterWithCause(IllegalArgumentException.class)
            .isDeadLetterWithCause(IllegalArgumentException.class, "bad");
        assertThat(Decision.later(Duration.ofMinutes(1)))
            .isLater()
            .isLater(Duration.ofMinutes(1));
        assertThat(Decision.suspend("paused"))
            .isSuspended()
            .isSuspendedWithReason("paused");
        assertThat(Decision.cancelled()).isCancelled();

        assertThatThrownBy(() -> assertThat(Decision.success()).isDeadLetter())
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("Expected Decision.DeadLetter");
    }
}
