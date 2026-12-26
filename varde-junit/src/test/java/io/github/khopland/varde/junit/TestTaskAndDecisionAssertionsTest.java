package io.github.khopland.varde.junit;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;

import static io.github.khopland.varde.junit.VardeAssertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestTaskAndDecisionAssertionsTest {

    @VardeName("source")
    interface SourceTopic extends TopicSpec<String> {}

    @VardeName("downstream")
    interface DownstreamTopic extends TopicSpec<String> {}

    @Test
    void assertsOnTestTaskInteractions() {
        Instant t0 = Instant.parse("2026-01-01T12:00:00Z");
        TestTask<String> task = TestTask.of(SourceTopic.class, "id-1", "hello")
            .withClock(InstantSource.fixed(t0))
            .withDeadline(t0.plusSeconds(30));

        assertThat(task)
            .stagedNoPushes()
            .stagedNoPushes(DownstreamTopic.class)
            .registeredNoCommitHooks()
            .hasNoSavedCursor();

        task.push(TaskDraft.of(DownstreamTopic.class, "child-1", "world"));
        task.onCommit(_ -> {});
        task.saveCursor("page-2");
        task.reportProgress(50, "halfway");
        task.recordOutcomeStep("validate");
        task.extendDeadline(Duration.ofMinutes(5));

        assertThat(task)
            .stagedPush(DownstreamTopic.class, "child-1")
            .stagedPush(DownstreamTopic.class, "child-1", "world")
            .stagedPush("downstream", "child-1")
            .registeredCommitHooks(1)
            .savedCursor("page-2")
            .reportedProgress(50)
            .reportedProgress(50, "halfway")
            .recordedOutcomeStep("validate")
            .deadlineAfter(t0.plus(Duration.ofMinutes(4)));

        assertThat(task).stagedPushes(DownstreamTopic.class).hasSize(1);

        assertThatThrownBy(() -> assertThat(task).stagedPush(DownstreamTopic.class, "missing", "x"))
            .isInstanceOf(AssertionError.class)
            .hasMessageContaining("downstream/child-1(world)");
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
