package io.github.khopland.varde.junit;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * End-to-end tests for PR 1 core runtime & retry polish:
 * - RetryPolicy exception classification (deadLetterAt/When, notCounting/When) in TaskHandler & Pipeline
 * - Staged downstream task.push(...) with automatic post-commit wake-up, atomicity, and parent/root lineage
 * - BatchDeadline interruption, extendDeadline, and interrupt-on-cancel
 * - Direct unpooled LISTEN connection bypassing HikariCP
 * - maxPayloadBytes push guard
 */
class CoreRuntimePolishTest {

    @VardeName("classified")
    interface ClassifiedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.standard()
                    .attempts(5)
                    .withBackoff(Duration.ofMillis(10), Duration.ofMillis(20))
                    .deadLetterAt(IllegalArgumentException.class)
                    .deadLetterWhen(t -> t instanceof IllegalStateException && "400".equals(t.getMessage())));
        }
    }

    @VardeName("classified-pipeline")
    interface ClassifiedPipelineTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.standard()
                    .attempts(5)
                    .withBackoff(Duration.ofMillis(10), Duration.ofMillis(20))
                    .deadLetterAt(IllegalArgumentException.class));
        }
    }

    @VardeName("uncounted")
    interface UncountedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.standard()
                    .attempts(1)
                    .withBackoff(Duration.ofMillis(15), Duration.ofMillis(15))
                    .withJitter(0.0)
                    .notCounting(SocketTimeoutException.class)
                    .notCountingWhen(t -> t instanceof IOException && "429".equals(t.getMessage())));
        }
    }

    @VardeName("hop-1")
    interface Hop1Topic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    // Long pollInterval (10s) on HOP_2 & HOP_3 proves staged task.push(...) wakes downstream immediately!
    @VardeName("hop-2")
    interface Hop2Topic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10));
        }
    }

    @VardeName("hop-3")
    interface Hop3Topic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10));
        }
    }

    @VardeName("aborted-push")
    interface AbortedPushTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("deadline-exceed")
    interface DeadlineExceedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(120))
                .retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("deadline-extend")
    interface DeadlineExtendTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(500))
                .retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("deadline-batch")
    interface DeadlineBatchTopic extends BatchTopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(120))
                .retryPolicy(RetryPolicy.none());
        }
    }

    @VardeName("cancel-interrupt")
    interface CancelInterruptTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("direct-listen-ping")
    interface DirectListenPingTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    private final AtomicInteger classifiedAttempts = new AtomicInteger();
    private final AtomicInteger pipelineAttempts = new AtomicInteger();
    private final AtomicInteger uncountedAttempts = new AtomicInteger();
    private final List<Integer> uncountedSeenFailures = new CopyOnWriteArrayList<>();
    private final List<String> uncountedIdempotencyKeys = new CopyOnWriteArrayList<>();

    private final AtomicReference<LineageRecord> hop1Seen = new AtomicReference<>();
    private final AtomicReference<LineageRecord> hop2Seen = new AtomicReference<>();
    private final AtomicReference<LineageRecord> hop3Seen = new AtomicReference<>();
    private final CountDownLatch hop3Done = new CountDownLatch(1);

    private final CountDownLatch cancelBlockedStarted = new CountDownLatch(1);
    private final AtomicBoolean cancelSawInterrupt = new AtomicBoolean();
    private final AtomicBoolean extendSucceeded = new AtomicBoolean();

    private record LineageRecord(long id, Long parentId, Long rootId) {}

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(100))
        .nodeLease(Duration.ofSeconds(2))
        .maxPayloadBytes(64)
        .handler((ClassifiedTopic) task -> {
            classifiedAttempts.incrementAndGet();
            if ("bad-arg".equals(task.payload())) {
                throw new IllegalArgumentException("malformed payload");
            }
            throw new IllegalStateException("400");
        })
        .handler((ClassifiedPipelineTopic) _ -> {
            pipelineAttempts.incrementAndGet();
            throw new IllegalArgumentException("batch bad input");
        })
        .handler((UncountedTopic) task -> {
            int attempt = uncountedAttempts.incrementAndGet();
            uncountedSeenFailures.add(task.failures());
            uncountedIdempotencyKeys.add(task.idempotencyKey());
            if (attempt == 1) {
                throw new SocketTimeoutException("downstream timeout");
            }
            if (attempt == 2) {
                throw new IOException("429");
            }
            return Decision.success();
        })
        .handler((Hop1Topic) task -> {
            hop1Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            task.push(Hop2Topic.class, task.identifier(), "from-1");
            return Decision.success();
        })
        .handler((Hop2Topic) task -> {
            hop2Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            task.coalesce(Hop3Topic.class, task.identifier(), "from-2");
            return Decision.success();
        })
        .handler((Hop3Topic) task -> {
            hop3Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            hop3Done.countDown();
            return Decision.success();
        })
        .handler((AbortedPushTopic) task -> {
            task.push(Hop3Topic.class, "should-never-exist", "nope");
            return Decision.filtered("not applicable");
        })
        .handler((DeadlineExceedTopic) _ -> {
            Thread.sleep(10_000);
            return Decision.success();
        })
        .handler((DeadlineExtendTopic) task -> {
            Instant initial = task.deadline();
            Instant extended = task.extendDeadline(Duration.ofSeconds(5));
            assertThat(extended).isAfter(initial);
            Thread.sleep(650);
            extendSucceeded.set(true);
            return Decision.success();
        })
        .handler((DeadlineBatchTopic) batch -> {
            Thread.sleep(10_000);
            return Map.of(batch.getFirst().id(), Decision.success());
        })
        .handler((CancelInterruptTopic) _ -> {
            cancelBlockedStarted.countDown();
            try {
                Thread.sleep(10_000);
                return Decision.success();
            } catch (InterruptedException e) {
                cancelSawInterrupt.set(true);
                throw e;
            }
        })
    );

    @Test
    void retryPolicyClassifiesDeadLetterExceptionsInSingleAndPipelineHandlers() {
        ext.varde().push(TaskDraft.of(ClassifiedTopic.class, "k1", "bad-arg"));
        ext.varde().push(TaskDraft.of(ClassifiedTopic.class, "k2", "http-400"));
        ext.varde().push(TaskDraft.of(ClassifiedPipelineTopic.class, "p1", "bad"));

        ext.awaitIdle(ClassifiedTopic.class, Duration.ofSeconds(5));
        ext.awaitIdle(ClassifiedPipelineTopic.class, Duration.ofSeconds(5));

        assertThat(classifiedAttempts.get()).isEqualTo(2);
        assertThat(ext.varde().admin().topic(ClassifiedTopic.class).deadLetters(10)).hasSize(2);

        assertThat(pipelineAttempts.get()).isEqualTo(1);
        assertThat(ext.varde().admin().topic(ClassifiedPipelineTopic.class).deadLetters(10)).hasSize(1);
    }

    @Test
    void uncountedExceptionsDoNotConsumeAttemptsAndKeepStableIdempotencyKey() throws Exception {
        PushResult pushed = ext.varde().push(TaskDraft.of(UncountedTopic.class, "u1", "ok"));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && uncountedAttempts.get() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(UncountedTopic.class, Duration.ofSeconds(5));

        assertThat(uncountedAttempts.get()).isEqualTo(3);
        assertThat(uncountedSeenFailures).containsExactly(0, 0, 0);
        assertThat(uncountedIdempotencyKeys).hasSize(3).containsOnly(uncountedIdempotencyKeys.getFirst());
        assertThat(uncountedIdempotencyKeys.getFirst()).startsWith("uncounted:" + pushed.taskId() + ":");
        assertThat(ext.varde().admin().topic(UncountedTopic.class).deadLetters(10)).isEmpty();
        assertThat(ext.varde().admin().topic(UncountedTopic.class).recentOutcomes(10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void stagedDownstreamPushWakesWorkersImmediatelyAndThreadsLineage() throws Exception {
        long t0 = System.nanoTime();
        PushResult root = ext.varde().push(TaskDraft.of(Hop1Topic.class, "order-42", "start"));

        // Must complete far faster than the 10s pollInterval on HOP_2 and HOP_3
        assertThat(hop3Done.await(7, TimeUnit.SECONDS)).isTrue();
        Duration elapsed = Duration.ofNanos(System.nanoTime() - t0);
        assertThat(elapsed).isLessThan(Duration.ofSeconds(8));

        LineageRecord h1 = hop1Seen.get();
        LineageRecord h2 = hop2Seen.get();
        LineageRecord h3 = hop3Seen.get();
        assertThat(h1).isEqualTo(new LineageRecord(root.taskId(), null, null));
        assertThat(h2.parentId()).isEqualTo(h1.id());
        assertThat(h2.rootId()).isEqualTo(h1.id());
        assertThat(h3.parentId()).isEqualTo(h2.id());
        assertThat(h3.rootId()).isEqualTo(h1.id());
    }

    @Test
    void stagedDownstreamPushIsDiscardedWhenTaskDoesNotSucceed() {
        ext.varde().push(TaskDraft.of(AbortedPushTopic.class, "a1", "x"));
        ext.awaitIdle(AbortedPushTopic.class, Duration.ofSeconds(5));

        assertThat(ext.varde().admin().topic(Hop3Topic.class).stats()).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
        assertThat(ext.varde().admin().topic(Hop3Topic.class).recentOutcomes(10)).isEmpty();
    }

    @Test
    void batchDeadlineInterruptsHungSingleAndBatchHandlers() {
        ext.varde().push(TaskDraft.of(DeadlineExceedTopic.class, "hung-1", "x"));
        ext.varde().push(TaskDraft.of(DeadlineBatchTopic.class, "hung-b", "x"));

        ext.awaitIdle(DeadlineExceedTopic.class, Duration.ofSeconds(5));
        ext.awaitIdle(DeadlineBatchTopic.class, Duration.ofSeconds(5));

        List<VardeAdmin.DeadLetterTask> singleDl = ext.varde().admin().topic(DeadlineExceedTopic.class).deadLetters(5);
        assertThat(singleDl).hasSize(1);
        assertThat(singleDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");

        List<VardeAdmin.DeadLetterTask> batchDl = ext.varde().admin().topic(DeadlineBatchTopic.class).deadLetters(5);
        assertThat(batchDl).hasSize(1);
        assertThat(batchDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");
    }

    @Test
    void extendDeadlineAllowsLongRunningHandlerToFinish() {
        ext.varde().push(TaskDraft.of(DeadlineExtendTopic.class, "ext-1", "x"));
        ext.awaitIdle(DeadlineExtendTopic.class, Duration.ofSeconds(5));

        assertThat(extendSucceeded.get()).isTrue();
        assertThat(ext.varde().admin().topic(DeadlineExtendTopic.class).deadLetters(5)).isEmpty();
        assertThat(ext.varde().admin().topic(DeadlineExtendTopic.class).recentOutcomes(5))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void cancelRequestInterruptsBlockedHandlerAndRecordsCancelled() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(CancelInterruptTopic.class, "c1", "x"));
        assertThat(cancelBlockedStarted.await(10, TimeUnit.SECONDS)).isTrue();

        long t0 = System.nanoTime();
        assertThat(ext.varde().admin().tasks(res.taskId()).cancel()).isEqualTo(1);
        ext.awaitIdle(CancelInterruptTopic.class, Duration.ofSeconds(7));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - t0);

        assertThat(elapsed).isLessThan(Duration.ofSeconds(8));
        assertThat(cancelSawInterrupt.get()).isTrue();
        assertThat(ext.varde().admin().topic(CancelInterruptTopic.class).recentOutcomes(5))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void maxPayloadBytesRejectsOversizedPushesAndAllowsWithinLimit() {
        String ok = "a".repeat(50);
        String tooBig = "a".repeat(80);

        assertThat(ext.varde().push(TaskDraft.of(Hop3Topic.class, "small", ok)).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThatThrownBy(() -> ext.varde().push(TaskDraft.of(Hop3Topic.class, "big", tooBig)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("VRD-E403")
            .hasMessageContaining("maxPayloadBytes")
            .hasMessageContaining("64 bytes");
    }

    @Test
    void listenLoopBypassesHikariPoolSoSingleConnectionPoolStillWorks() throws Exception {
        CountDownLatch handled = new CountDownLatch(1);

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource singleConnPool = db.newPool(1);
             HikariDataSource hbPool = db.newPool(2)) {

            Varde engine = Varde.builder(singleConnPool)
                .heartbeatDataSource(hbPool)
                .migrateSchema(false)
                .listenNotifications(true)
                .maxDbInFlight(1)
                .handler((DirectListenPingTopic) _ -> {
                    handled.countDown();
                    return Decision.success();
                })
                .build();
            engine.start();
            try {
                assertThat(((VardeEngine) engine).usesDirectListenConnection()).isTrue();
                // If LISTEN had taken the lone Hikari connection, push + claim would deadlock!
                engine.push(TaskDraft.of(DirectListenPingTopic.class, "p1", "hello"));
                assertThat(handled.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                engine.close();
            }
        }
    }

    @Test
    void testTaskCapturesStagedPushesLineageAndDeadlineExtensions() {
        TestTask<String> task = TestTask.of(Hop1Topic.class, "id-1", "payload")
            .withLineage(10L, 1L);
        assertThat(task.parentId()).isEqualTo(10L);
        assertThat(task.rootId()).isEqualTo(1L);
        assertThat(task.idempotencyKey()).startsWith("hop-1:" + task.id() + ":");

        task.push(Hop2Topic.class, "child-1", "v1");
        task.coalesce(Hop3Topic.class, "child-2", "v2");

        assertThat(task.stagedPushes()).hasSize(2);
        assertThat(task.stagedPushes(Hop2Topic.class)).hasSize(1);
        assertThat(task.stagedPushes(Hop2Topic.class).getFirst().payload()).isEqualTo("v1");
        assertThat(task.stagedPushes(Hop3Topic.class)).hasSize(1);

        Instant extended = task.extendDeadline(Duration.ofHours(2));
        assertThat(task.deadline()).isEqualTo(extended);
    }
}
