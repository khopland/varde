package io.github.khopland.varde.junit;


import io.github.khopland.varde.CompletedTask;
import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.TaskOutcome;
import io.github.khopland.varde.TopicRef;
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
import io.github.khopland.varde.TopicStats;
import io.github.khopland.varde.Varde;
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

    static final TopicRef<String> CLASSIFIED_TOPIC = TopicRef.of("classified", String.class);
    interface ClassifiedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return CLASSIFIED_TOPIC; }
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

    static final TopicRef<String> CLASSIFIED_PIPELINE_TOPIC = TopicRef.of("classified-pipeline", String.class);
    interface ClassifiedPipelineTopic extends BatchTopicHandler<String> {
        @Override default TopicRef<String> topic() { return CLASSIFIED_PIPELINE_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.standard()
                    .attempts(5)
                    .withBackoff(Duration.ofMillis(10), Duration.ofMillis(20))
                    .deadLetterAt(IllegalArgumentException.class));
        }
    }

    static final TopicRef<String> UNCOUNTED_TOPIC = TopicRef.of("uncounted", String.class);
    interface UncountedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return UNCOUNTED_TOPIC; }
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

    static final TopicRef<String> HOP1_TOPIC = TopicRef.of("hop-1", String.class);
    interface Hop1Topic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HOP1_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    // Long pollInterval (10s) on HOP_2 & HOP_3 proves staged task.push(...) wakes downstream immediately!
    static final TopicRef<String> HOP2_TOPIC = TopicRef.of("hop-2", String.class);
    interface Hop2Topic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HOP2_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10));
        }
    }

    static final TopicRef<String> HOP3_TOPIC = TopicRef.of("hop-3", String.class);
    interface Hop3Topic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return HOP3_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10));
        }
    }

    static final TopicRef<String> ABORTED_PUSH_TOPIC = TopicRef.of("aborted-push", String.class);
    interface AbortedPushTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return ABORTED_PUSH_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> DEADLINE_EXCEED_TOPIC = TopicRef.of("deadline-exceed", String.class);
    interface DeadlineExceedTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DEADLINE_EXCEED_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(120))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> DEADLINE_EXTEND_TOPIC = TopicRef.of("deadline-extend", String.class);
    interface DeadlineExtendTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DEADLINE_EXTEND_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(500))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> DEADLINE_BATCH_TOPIC = TopicRef.of("deadline-batch", String.class);
    interface DeadlineBatchTopic extends BatchTopicHandler<String> {
        @Override default TopicRef<String> topic() { return DEADLINE_BATCH_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
                .batchDeadline(Duration.ofMillis(120))
                .retryPolicy(RetryPolicy.none());
        }
    }

    static final TopicRef<String> CANCEL_INTERRUPT_TOPIC = TopicRef.of("cancel-interrupt", String.class);
    interface CancelInterruptTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return CANCEL_INTERRUPT_TOPIC; }
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20));
        }
    }

    static final TopicRef<String> DIRECT_LISTEN_PING_TOPIC = TopicRef.of("direct-listen-ping", String.class);
    interface DirectListenPingTopic extends TopicHandler<String> {
        @Override default TopicRef<String> topic() { return DIRECT_LISTEN_PING_TOPIC; }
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
            task.push(HOP2_TOPIC, task.identifier(), "from-1");
            return Decision.success();
        })
        .handler((Hop2Topic) task -> {
            hop2Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            task.coalesce(HOP3_TOPIC, task.identifier(), "from-2");
            return Decision.success();
        })
        .handler((Hop3Topic) task -> {
            hop3Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            hop3Done.countDown();
            return Decision.success();
        })
        .handler((AbortedPushTopic) task -> {
            task.push(HOP3_TOPIC, "should-never-exist", "nope");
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
        ext.varde().push(TaskDraft.of(CLASSIFIED_TOPIC, "k1", "bad-arg"));
        ext.varde().push(TaskDraft.of(CLASSIFIED_TOPIC, "k2", "http-400"));
        ext.varde().push(TaskDraft.of(CLASSIFIED_PIPELINE_TOPIC, "p1", "bad"));

        ext.awaitIdle(CLASSIFIED_TOPIC, Duration.ofSeconds(5));
        ext.awaitIdle(CLASSIFIED_PIPELINE_TOPIC, Duration.ofSeconds(5));

        assertThat(classifiedAttempts.get()).isEqualTo(2);
        assertThat(ext.varde().admin().topic(CLASSIFIED_TOPIC).deadLetters(10)).hasSize(2);

        assertThat(pipelineAttempts.get()).isEqualTo(1);
        assertThat(ext.varde().admin().topic(CLASSIFIED_PIPELINE_TOPIC).deadLetters(10)).hasSize(1);
    }

    @Test
    void uncountedExceptionsDoNotConsumeAttemptsAndKeepStableIdempotencyKey() throws Exception {
        PushResult pushed = ext.varde().push(TaskDraft.of(UNCOUNTED_TOPIC, "u1", "ok"));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && uncountedAttempts.get() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(UNCOUNTED_TOPIC, Duration.ofSeconds(5));

        assertThat(uncountedAttempts.get()).isEqualTo(3);
        assertThat(uncountedSeenFailures).containsExactly(0, 0, 0);
        assertThat(uncountedIdempotencyKeys).hasSize(3).containsOnly(uncountedIdempotencyKeys.getFirst());
        assertThat(uncountedIdempotencyKeys.getFirst()).startsWith("uncounted:" + pushed.taskId() + ":");
        assertThat(ext.varde().admin().topic(UNCOUNTED_TOPIC).deadLetters(10)).isEmpty();
        assertThat(ext.varde().admin().topic(UNCOUNTED_TOPIC).recentOutcomes(10))
            .extracting(CompletedTask::outcome)
            .containsExactly(TaskOutcome.SUCCEEDED);
    }

    @Test
    void stagedDownstreamPushWakesWorkersImmediatelyAndThreadsLineage() throws Exception {
        long t0 = System.nanoTime();
        PushResult root = ext.varde().push(TaskDraft.of(HOP1_TOPIC, "order-42", "start"));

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
        ext.varde().push(TaskDraft.of(ABORTED_PUSH_TOPIC, "a1", "x"));
        ext.awaitIdle(ABORTED_PUSH_TOPIC, Duration.ofSeconds(5));

        assertThat(ext.varde().admin().topic(HOP3_TOPIC).stats()).isEqualTo(new TopicStats(0, 0, 0, 0, 0));
        assertThat(ext.varde().admin().topic(HOP3_TOPIC).recentOutcomes(10)).isEmpty();
    }

    @Test
    void batchDeadlineInterruptsHungSingleAndBatchHandlers() {
        ext.varde().push(TaskDraft.of(DEADLINE_EXCEED_TOPIC, "hung-1", "x"));
        ext.varde().push(TaskDraft.of(DEADLINE_BATCH_TOPIC, "hung-b", "x"));

        ext.awaitIdle(DEADLINE_EXCEED_TOPIC, Duration.ofSeconds(5));
        ext.awaitIdle(DEADLINE_BATCH_TOPIC, Duration.ofSeconds(5));

        List<DeadLetterTask> singleDl = ext.varde().admin().topic(DEADLINE_EXCEED_TOPIC).deadLetters(5);
        assertThat(singleDl).hasSize(1);
        assertThat(singleDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");

        List<DeadLetterTask> batchDl = ext.varde().admin().topic(DEADLINE_BATCH_TOPIC).deadLetters(5);
        assertThat(batchDl).hasSize(1);
        assertThat(batchDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");
    }

    @Test
    void extendDeadlineAllowsLongRunningHandlerToFinish() {
        ext.varde().push(TaskDraft.of(DEADLINE_EXTEND_TOPIC, "ext-1", "x"));
        ext.awaitIdle(DEADLINE_EXTEND_TOPIC, Duration.ofSeconds(5));

        assertThat(extendSucceeded.get()).isTrue();
        assertThat(ext.varde().admin().topic(DEADLINE_EXTEND_TOPIC).deadLetters(5)).isEmpty();
        assertThat(ext.varde().admin().topic(DEADLINE_EXTEND_TOPIC).recentOutcomes(5))
            .extracting(CompletedTask::outcome)
            .containsExactly(TaskOutcome.SUCCEEDED);
    }

    @Test
    void cancelRequestInterruptsBlockedHandlerAndRecordsCancelled() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(CANCEL_INTERRUPT_TOPIC, "c1", "x"));
        assertThat(cancelBlockedStarted.await(10, TimeUnit.SECONDS)).isTrue();

        long t0 = System.nanoTime();
        assertThat(ext.varde().admin().tasks(res.taskId()).cancel()).isEqualTo(1);
        ext.awaitIdle(CANCEL_INTERRUPT_TOPIC, Duration.ofSeconds(7));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - t0);

        assertThat(elapsed).isLessThan(Duration.ofSeconds(8));
        assertThat(cancelSawInterrupt.get()).isTrue();
        assertThat(ext.varde().admin().topic(CANCEL_INTERRUPT_TOPIC).recentOutcomes(5))
            .extracting(CompletedTask::outcome)
            .containsExactly(TaskOutcome.CANCELLED);
    }

    @Test
    void maxPayloadBytesRejectsOversizedPushesAndAllowsWithinLimit() {
        String ok = "a".repeat(50);
        String tooBig = "a".repeat(80);

        assertThat(ext.varde().push(TaskDraft.of(HOP3_TOPIC, "small", ok)).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThatThrownBy(() -> ext.varde().push(TaskDraft.of(HOP3_TOPIC, "big", tooBig)))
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
                engine.push(TaskDraft.of(DIRECT_LISTEN_PING_TOPIC, "p1", "hello"));
                assertThat(handled.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                engine.close();
            }
        }
    }

    @Test
    void testTaskCapturesStagedPushesLineageAndDeadlineExtensions() {
        TestTask<String> task = TestTask.of(HOP1_TOPIC, "id-1", "payload")
            .withLineage(10L, 1L);
        assertThat(task.parentId()).isEqualTo(10L);
        assertThat(task.rootId()).isEqualTo(1L);
        assertThat(task.idempotencyKey()).startsWith("hop-1:" + task.id() + ":");

        task.push(HOP2_TOPIC, "child-1", "v1");
        task.coalesce(HOP3_TOPIC, "child-2", "v2");

        assertThat(task.stagedPushes()).hasSize(2);
        assertThat(task.stagedPushes(HOP2_TOPIC)).hasSize(1);
        assertThat(task.stagedPushes(HOP2_TOPIC).getFirst().payload()).isEqualTo("v1");
        assertThat(task.stagedPushes(HOP3_TOPIC)).hasSize(1);

        Instant extended = task.extendDeadline(Duration.ofHours(2));
        assertThat(task.deadline()).isEqualTo(extended);
    }
}
