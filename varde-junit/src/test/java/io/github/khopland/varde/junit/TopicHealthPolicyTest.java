package io.github.khopland.varde.junit;

import java.time.Duration;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TopicHealthPolicyTest {

    @VardeName("sla-failures")
    static final class FailureRateHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options
                .retryPolicy(RetryPolicy.standard().attempts(1))
                .healthPolicy(TopicHealthPolicy.builder()
                    .maxFailureRate(0.25)
                    .failureWindow(Duration.ofMinutes(10))
                    .minSamples(4)
                    .build());
        }

        @Override
        public Decision handle(Task<String> task) {
            if ("fail".equals(task.payload())) {
                return Decision.deadLetter(new IllegalStateException("boom"));
            }
            return Decision.success();
        }
    }

    @VardeName("sla-idle")
    static final class IdleHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.healthPolicy(TopicHealthPolicy.maxIdleTime(Duration.ofMinutes(2)));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @VardeName("sla-depth")
    static final class QueueSizeHandler implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options.healthPolicy(TopicHealthPolicy.maxQueueSize(2));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create()
        .manualProcessing()
        .configure(b -> b
            .maxTotalQueueSize(4)
            .handler(new FailureRateHandler())
            .handler(new IdleHandler())
            .handler(new QueueSizeHandler()));

    @Test
    void failureRateDegradesHealthWhenThresholdExceededAndRecoversAfterWindow() {
        // Below minSamples (3 < 4): still UP even though 2/3 failed
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-1", "ok"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "bad-1", "fail"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "bad-2", "fail"));
        ext.tester().drain(FailureRateHandler.class);

        VardeHealth beforeMinSamples = ext.varde().health();
        assertThat(beforeMinSamples.status()).isEqualTo(VardeHealth.Status.UP);
        assertThat(beforeMinSamples.topicIssues()).isEmpty();

        // Add 2 more successes -> 2/5 = 40% (> 25%) and 5 >= minSamples(4) -> DEGRADED
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-2", "ok"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-3", "ok"));
        ext.tester().drain(FailureRateHandler.class);

        VardeHealth degraded = ext.varde().health();
        assertThat(degraded.status()).isEqualTo(VardeHealth.Status.DEGRADED);
        assertThat(degraded.topicConfigDrifts()).isEmpty();
        assertThat(degraded.topicIssues())
            .hasSize(1)
            .first()
            .satisfies(issue -> {
                assertThat(issue.topic()).isEqualTo("sla-failures");
                assertThat(issue.kind()).isEqualTo(VardeHealth.IssueKind.FAILURE_RATE);
                assertThat(issue.detail()).contains("40.0%");
            });

        // Clear dead letters and advance past the 10-minute window -> recovers to UP
        long[] deadIds = ext.varde().admin().topic("sla-failures").deadLetters(10).stream()
            .mapToLong(d -> d.taskId())
            .toArray();
        assertThat(ext.varde().admin().topic("sla-failures").tasks(deadIds).discard()).isEqualTo(2);
        ext.advanceClock(Duration.ofMinutes(11));

        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-4", "ok"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-5", "ok"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-6", "ok"));
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "ok-7", "ok"));
        ext.tester().drain(FailureRateHandler.class);

        VardeHealth recovered = ext.varde().health();
        assertThat(recovered.status()).isEqualTo(VardeHealth.Status.UP);
        assertThat(recovered.topicIssues()).isEmpty();
    }

    @Test
    void idleTimeDegradesHealthWhenReadyTasksWaitTooLongAndRecoversOnDrain() {
        // Empty queue is healthy
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);

        // Push a ready task (held in manual mode) and advance clock within threshold (1m < 2m)
        ext.varde().push(TaskDraft.of(IdleHandler.class, "k1", "v1"));
        ext.advanceClock(Duration.ofMinutes(1));
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);

        // Advance past threshold (3m > 2m) -> DEGRADED with IDLE_TIME issue
        ext.advanceClock(Duration.ofMinutes(2));
        VardeHealth stalled = ext.varde().health();
        assertThat(stalled.status()).isEqualTo(VardeHealth.Status.DEGRADED);
        assertThat(stalled.topicIssues())
            .hasSize(1)
            .first()
            .satisfies(issue -> {
                assertThat(issue.topic()).isEqualTo("sla-idle");
                assertThat(issue.kind()).isEqualTo(VardeHealth.IssueKind.IDLE_TIME);
                assertThat(issue.detail()).contains("1 ready");
            });

        // Drain the stalled task -> back to UP
        ext.tester().drain(IdleHandler.class);
        VardeHealth afterDrain = ext.varde().health();
        assertThat(afterDrain.status()).isEqualTo(VardeHealth.Status.UP);
        assertThat(afterDrain.topicIssues()).isEmpty();
    }

    @Test
    void queueSizeDegradesHealthWhenThresholdExceededAndRecoversOnDrain() {
        // At threshold (1 ready + 1 scheduled = 2 <= 2): still UP
        ext.varde().push(TaskDraft.of(QueueSizeHandler.class, "q1", "v1"));
        ext.varde().push(TaskDraft.of(QueueSizeHandler.class, "q2", "v2").toBuilder().delay(Duration.ofMinutes(5)).build());
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);

        // Exceed threshold (3 > 2) -> DEGRADED with QUEUE_SIZE issue
        ext.varde().push(TaskDraft.of(QueueSizeHandler.class, "q3", "v3"));
        VardeHealth overloaded = ext.varde().health();
        assertThat(overloaded.status()).isEqualTo(VardeHealth.Status.DEGRADED);
        assertThat(overloaded.topicIssues())
            .hasSize(1)
            .first()
            .satisfies(issue -> {
                assertThat(issue.topic()).isEqualTo("sla-depth");
                assertThat(issue.kind()).isEqualTo(VardeHealth.IssueKind.QUEUE_SIZE);
                assertThat(issue.detail()).contains("queue size 3 exceeds max 2");
            });

        // Drain the 2 ready tasks (leaving 1 scheduled <= 2) -> back to UP
        ext.tester().drain(QueueSizeHandler.class);
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);
        assertThat(ext.varde().health().topicIssues()).isEmpty();
    }

    @Test
    void totalQueueSizeDegradesHealthAcrossTopics() {
        // 2 on sla-depth (within its max of 2) + 2 on sla-idle = 4 <= global max of 4: still UP
        ext.varde().push(TaskDraft.of(QueueSizeHandler.class, "t1", "v1"));
        ext.varde().push(TaskDraft.of(QueueSizeHandler.class, "t2", "v2"));
        ext.varde().push(TaskDraft.of(IdleHandler.class, "t3", "v3"));
        ext.varde().push(TaskDraft.of(IdleHandler.class, "t4", "v4"));
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);

        // One more on sla-failures -> total = 5 > 4 -> TOTAL_QUEUE_SIZE issue even though no single topic breached
        ext.varde().push(TaskDraft.of(FailureRateHandler.class, "t5", "ok"));
        VardeHealth overloaded = ext.varde().health();
        assertThat(overloaded.status()).isEqualTo(VardeHealth.Status.DEGRADED);
        assertThat(overloaded.topicIssues())
            .hasSize(1)
            .first()
            .satisfies(issue -> {
                assertThat(issue.topic()).isEqualTo(VardeHealth.TopicIssue.ALL_TOPICS);
                assertThat(issue.kind()).isEqualTo(VardeHealth.IssueKind.TOTAL_QUEUE_SIZE);
                assertThat(issue.detail()).contains("total queue size 5");
            });

        // Drain one topic -> total drops to 4 -> back to UP
        ext.tester().drain(FailureRateHandler.class);
        assertThat(ext.varde().health().status()).isEqualTo(VardeHealth.Status.UP);
        assertThat(ext.varde().health().topicIssues()).isEmpty();
    }

    @Test
    void validatesPolicyBounds() {
        assertThatThrownBy(() -> TopicHealthPolicy.builder().build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicHealthPolicy.maxFailureRate(-0.1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicHealthPolicy.maxFailureRate(1.0))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicHealthPolicy.maxIdleTime(Duration.ZERO))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicHealthPolicy.maxQueueSize(-1))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(TopicHealthPolicy.maxQueueSize(0).maxQueueSize()).isEqualTo(0L);
        assertThatThrownBy(() -> TopicHealthPolicy.builder()
            .maxFailureRate(0.1)
            .failureWindow(Duration.ZERO)
            .build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TopicHealthPolicy.builder()
            .maxFailureRate(0.1)
            .minSamples(0)
            .build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> io.github.khopland.varde.Varde.builder(ext.dataSource()).maxTotalQueueSize(-1))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
