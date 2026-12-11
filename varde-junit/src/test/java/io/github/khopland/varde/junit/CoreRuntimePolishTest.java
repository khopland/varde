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

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.steps.Pipeline;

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

    private static final TopicRef<String> CLASSIFIED = TopicRef.of("classified", String.class);
    private static final TopicRef<String> CLASSIFIED_PIPELINE = TopicRef.of("classified-pipeline", String.class);
    private static final TopicRef<String> UNCOUNTED = TopicRef.of("uncounted", String.class);
    private static final TopicRef<String> HOP_1 = TopicRef.of("hop-1", String.class);
    private static final TopicRef<String> HOP_2 = TopicRef.of("hop-2", String.class);
    private static final TopicRef<String> HOP_3 = TopicRef.of("hop-3", String.class);
    private static final TopicRef<String> ABORTED_PUSH = TopicRef.of("aborted-push", String.class);
    private static final TopicRef<String> DEADLINE_EXCEED = TopicRef.of("deadline-exceed", String.class);
    private static final TopicRef<String> DEADLINE_EXTEND = TopicRef.of("deadline-extend", String.class);
    private static final TopicRef<String> DEADLINE_BATCH = TopicRef.of("deadline-batch", String.class);
    private static final TopicRef<String> CANCEL_INTERRUPT = TopicRef.of("cancel-interrupt", String.class);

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
        .topic(CLASSIFIED, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard()
                .attempts(5)
                .withBackoff(Duration.ofMillis(10), Duration.ofMillis(20))
                .deadLetterAt(IllegalArgumentException.class)
                .deadLetterWhen(t -> t instanceof IllegalStateException && "400".equals(t.getMessage())))
            .build(), task -> {
                classifiedAttempts.incrementAndGet();
                if ("bad-arg".equals(task.payload())) {
                    throw new IllegalArgumentException("malformed payload");
                }
                throw new IllegalStateException("400");
            })
        .topicBatch(CLASSIFIED_PIPELINE, TopicOptions.builder()
            .concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard()
                .attempts(5)
                .withBackoff(Duration.ofMillis(10), Duration.ofMillis(20))
                .deadLetterAt(IllegalArgumentException.class))
            .build(), Pipeline.<String>builder()
                .withEach((task, _) -> {
                    pipelineAttempts.incrementAndGet();
                    throw new IllegalArgumentException("pipeline bad input");
                })
                .build())
        .topic(UNCOUNTED, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .retryPolicy(RetryPolicy.standard()
                .attempts(1)
                .withBackoff(Duration.ofMillis(15), Duration.ofMillis(15))
                .withJitter(0.0)
                .notCounting(SocketTimeoutException.class)
                .notCountingWhen(t -> t instanceof IOException && "429".equals(t.getMessage())))
            .build(), task -> {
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
        // Long pollInterval (10s) on HOP_2 & HOP_3 proves staged task.push(...) wakes downstream immediately!
        .topic(HOP_1, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            hop1Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            task.push(HOP_2, task.identifier(), "from-1");
            return Decision.success();
        })
        .topic(HOP_2, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10)).build(), task -> {
            hop2Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            task.coalesce(HOP_3, task.identifier(), "from-2");
            return Decision.success();
        })
        .topic(HOP_3, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofSeconds(10)).build(), task -> {
            hop3Seen.set(new LineageRecord(task.id(), task.parentId(), task.rootId()));
            hop3Done.countDown();
            return Decision.success();
        })
        .topic(ABORTED_PUSH, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(), task -> {
            task.push(HOP_3, "should-never-exist", "nope");
            return Decision.filtered("not applicable");
        })
        .topic(DEADLINE_EXCEED, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .batchDeadline(Duration.ofMillis(120))
            .retryPolicy(RetryPolicy.none())
            .build(), _ -> {
                Thread.sleep(10_000);
                return Decision.success();
            })
        .topic(DEADLINE_EXTEND, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .batchDeadline(Duration.ofMillis(500))
            .retryPolicy(RetryPolicy.none())
            .build(), task -> {
                Instant initial = task.deadline();
                Instant extended = task.extendDeadline(Duration.ofSeconds(5));
                assertThat(extended).isAfter(initial);
                Thread.sleep(650);
                extendSucceeded.set(true);
                return Decision.success();
            })
        .topicBatch(DEADLINE_BATCH, TopicOptions.builder()
            .concurrency(1).batchSize(2).pollInterval(Duration.ofMillis(20))
            .batchDeadline(Duration.ofMillis(120))
            .retryPolicy(RetryPolicy.none())
            .build(), batch -> {
                Thread.sleep(10_000);
                return Map.of(batch.getFirst().id(), Decision.success());
            })
        .topic(CANCEL_INTERRUPT, TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20))
            .build(), _ -> {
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
        ext.varde().push(TaskDraft.of(CLASSIFIED, "k1", "bad-arg"));
        ext.varde().push(TaskDraft.of(CLASSIFIED, "k2", "http-400"));
        ext.varde().push(TaskDraft.of(CLASSIFIED_PIPELINE, "p1", "bad"));

        ext.awaitIdle(CLASSIFIED, Duration.ofSeconds(5));
        ext.awaitIdle(CLASSIFIED_PIPELINE, Duration.ofSeconds(5));

        assertThat(classifiedAttempts.get()).isEqualTo(2);
        assertThat(ext.varde().admin().deadLetters(CLASSIFIED, 10)).hasSize(2);

        assertThat(pipelineAttempts.get()).isEqualTo(1);
        assertThat(ext.varde().admin().deadLetters(CLASSIFIED_PIPELINE, 10)).hasSize(1);
    }

    @Test
    void uncountedExceptionsDoNotConsumeAttemptsAndKeepStableIdempotencyKey() throws Exception {
        PushResult pushed = ext.varde().push(TaskDraft.of(UNCOUNTED, "u1", "ok"));

        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline && uncountedAttempts.get() < 3) {
            Thread.sleep(20);
        }
        ext.awaitIdle(UNCOUNTED, Duration.ofSeconds(5));

        assertThat(uncountedAttempts.get()).isEqualTo(3);
        assertThat(uncountedSeenFailures).containsExactly(0, 0, 0);
        assertThat(uncountedIdempotencyKeys).containsExactly(
            "uncounted:" + pushed.taskId(),
            "uncounted:" + pushed.taskId(),
            "uncounted:" + pushed.taskId()
        );
        assertThat(ext.varde().admin().deadLetters(UNCOUNTED, 10)).isEmpty();
        assertThat(ext.varde().admin().recentOutcomes(UNCOUNTED, 10))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void stagedDownstreamPushWakesWorkersImmediatelyAndThreadsLineage() throws Exception {
        long t0 = System.nanoTime();
        PushResult root = ext.varde().push(TaskDraft.of(HOP_1, "order-42", "start"));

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
        ext.varde().push(TaskDraft.of(ABORTED_PUSH, "a1", "x"));
        ext.awaitIdle(ABORTED_PUSH, Duration.ofSeconds(5));

        assertThat(ext.varde().admin().stats(HOP_3)).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
        assertThat(ext.varde().admin().recentOutcomes(HOP_3, 10)).isEmpty();
    }

    @Test
    void batchDeadlineInterruptsHungSingleAndBatchHandlers() {
        ext.varde().push(TaskDraft.of(DEADLINE_EXCEED, "hung-1", "x"));
        ext.varde().push(TaskDraft.of(DEADLINE_BATCH, "hung-b", "x"));

        ext.awaitIdle(DEADLINE_EXCEED, Duration.ofSeconds(5));
        ext.awaitIdle(DEADLINE_BATCH, Duration.ofSeconds(5));

        List<VardeAdmin.DeadLetterTask> singleDl = ext.varde().admin().deadLetters(DEADLINE_EXCEED, 5);
        assertThat(singleDl).hasSize(1);
        assertThat(singleDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");

        List<VardeAdmin.DeadLetterTask> batchDl = ext.varde().admin().deadLetters(DEADLINE_BATCH, 5);
        assertThat(batchDl).hasSize(1);
        assertThat(batchDl.getFirst().lastError()).contains("Batch deadline of PT0.12S exceeded");
    }

    @Test
    void extendDeadlineAllowsLongRunningHandlerToFinish() {
        ext.varde().push(TaskDraft.of(DEADLINE_EXTEND, "ext-1", "x"));
        ext.awaitIdle(DEADLINE_EXTEND, Duration.ofSeconds(5));

        assertThat(extendSucceeded.get()).isTrue();
        assertThat(ext.varde().admin().deadLetters(DEADLINE_EXTEND, 5)).isEmpty();
        assertThat(ext.varde().admin().recentOutcomes(DEADLINE_EXTEND, 5))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.SUCCEEDED);
    }

    @Test
    void cancelRequestInterruptsBlockedHandlerAndRecordsCancelled() throws Exception {
        PushResult res = ext.varde().push(TaskDraft.of(CANCEL_INTERRUPT, "c1", "x"));
        assertThat(cancelBlockedStarted.await(10, TimeUnit.SECONDS)).isTrue();

        long t0 = System.nanoTime();
        assertThat(ext.varde().admin().cancel(res.taskId())).isEqualTo(1);
        ext.awaitIdle(CANCEL_INTERRUPT, Duration.ofSeconds(7));
        Duration elapsed = Duration.ofNanos(System.nanoTime() - t0);

        assertThat(elapsed).isLessThan(Duration.ofSeconds(8));
        assertThat(cancelSawInterrupt.get()).isTrue();
        assertThat(ext.varde().admin().recentOutcomes(CANCEL_INTERRUPT, 5))
            .extracting(VardeAdmin.CompletedTask::outcome)
            .containsExactly(VardeAdmin.Outcome.CANCELLED);
    }

    @Test
    void maxPayloadBytesRejectsOversizedPushesAndAllowsWithinLimit() {
        String ok = "a".repeat(50);
        String tooBig = "a".repeat(80);

        assertThat(ext.varde().push(TaskDraft.of(HOP_3, "small", ok)).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThatThrownBy(() -> ext.varde().push(TaskDraft.of(HOP_3, "big", tooBig)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("exceeding maxPayloadBytes=64");
    }

    @Test
    void listenLoopBypassesHikariPoolSoSingleConnectionPoolStillWorks() throws Exception {
        TopicRef<String> ping = TopicRef.of("direct-listen-ping", String.class);
        CountDownLatch handled = new CountDownLatch(1);

        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase();
             HikariDataSource singleConnPool = db.newPool(1);
             HikariDataSource hbPool = db.newPool(2)) {

            Varde engine = Varde.builder(singleConnPool)
                .heartbeatDataSource(hbPool)
                .migrateSchema(false)
                .managePartitions(false)
                .listenNotifications(true)
                .maxDbInFlight(1)
                .topic(ping, TopicOptions.builder().concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build(),
                    _ -> {
                        handled.countDown();
                        return Decision.success();
                    })
                .build();
            engine.start();
            try {
                assertThat(((VardeEngine) engine).usesDirectListenConnection()).isTrue();
                // If LISTEN had taken the lone Hikari connection, push + claim would deadlock!
                engine.push(TaskDraft.of(ping, "p1", "hello"));
                assertThat(handled.await(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                engine.close();
            }
        }
    }

    @Test
    void testTaskCapturesStagedPushesLineageAndDeadlineExtensions() {
        TestTask<String> task = TestTask.of(HOP_1, "id-1", "payload")
            .withLineage(10L, 1L);
        assertThat(task.parentId()).isEqualTo(10L);
        assertThat(task.rootId()).isEqualTo(1L);
        assertThat(task.idempotencyKey()).isEqualTo("hop-1:" + task.id());

        task.push(HOP_2, "child-1", "v1");
        task.coalesce(HOP_3, "child-2", "v2");

        assertThat(task.stagedPushes()).hasSize(2);
        assertThat(task.stagedPushes(HOP_2)).hasSize(1);
        assertThat(task.stagedPushes(HOP_2).getFirst().payload()).isEqualTo("v1");
        assertThat(task.stagedPushes(HOP_3)).hasSize(1);

        Instant extended = task.extendDeadline(Duration.ofHours(2));
        assertThat(task.deadline()).isEqualTo(extended);
    }
}
