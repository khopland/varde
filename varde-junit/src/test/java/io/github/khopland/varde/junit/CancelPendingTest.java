package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** {@code cancelPending(topic, identifier)} removes only never-claimed waiting tasks, transactionally. */
class CancelPendingTest {

    @VardeName("cp-queued")
    interface QueuedTopic extends TopicSpec<String> {}

    @VardeName("cp-worked")
    interface WorkedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(2).batchSize(1).pollInterval(Duration.ofMillis(20))
                .retryPolicy(RetryPolicy.exponential(Duration.ofHours(1), Duration.ofHours(1)));
        }
    }

    @VardeName("cp-never-pushed")
    interface NeverPushedTopic extends TopicSpec<String> {}

    private final CountDownLatch blockStarted = new CountDownLatch(1);
    private final CountDownLatch releaseBlock = new CountDownLatch(1);
    private final AtomicInteger blockRuns = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .producerTopic(QueuedTopic.class, _ -> {})
        .handler((WorkedTopic) task -> {
            if ("block".equals(task.payload())) {
                blockRuns.incrementAndGet();
                blockStarted.countDown();
                releaseBlock.await(10, TimeUnit.SECONDS);
                return Decision.success();
            }
            return Decision.retry(new IllegalStateException("boom"));
        }));

    @Test
    void cancelsReadyScheduledDedupAndCoalescedTasksForOnlyThatIdentifier() {
        Varde varde = ext.varde();
        long ready = varde.push(TaskDraft.of(QueuedTopic.class, "order-1", "a")).taskId();
        long scheduled = varde.push(TaskDraft.builder(QueuedTopic.class, "order-1").payload("b").delay(Duration.ofHours(1)).build()).taskId();
        long dedup = varde.push(TaskDraft.builder(QueuedTopic.class, "order-1").payload("c").dedupKey("ship-1").build()).taskId();
        long coalesced = varde.push(TaskDraft.builder(QueuedTopic.class, "order-1").payload("d").coalesce().build()).taskId();
        long other = varde.push(TaskDraft.of(QueuedTopic.class, "order-2", "e")).taskId();

        assertThat(varde.cancelPending(QueuedTopic.class, "order-1")).isEqualTo(4);

        for (long id : new long[] { ready, scheduled, dedup, coalesced }) {
            assertThat(state(id)).isEqualTo("cancelled");
        }
        assertThat(state(other)).isEqualTo("ready");
        assertThat(varde.cancelPending(QueuedTopic.class, "order-1")).isZero();

        // The freed dedup key and coalesce slot accept new tasks
        assertThat(varde.push(TaskDraft.builder(QueuedTopic.class, "order-1").payload("c2").dedupKey("ship-1").build()).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(varde.push(TaskDraft.builder(QueuedTopic.class, "order-1").payload("d2").coalesce().build()).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
    }

    @Test
    void unknownTopicCancelsNothing() {
        assertThat(ext.varde().cancelPending(NeverPushedTopic.class, "x")).isZero();
    }

    @Test
    void rollsBackWithTheCallersTransaction() throws Exception {
        long id = ext.varde().push(TaskDraft.of(QueuedTopic.class, "order-1", "a")).taskId();

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            Varde.Pusher pusher = ext.varde().on(conn);
            long sameTx = pusher.push(TaskDraft.of(QueuedTopic.class, "order-1", "b")).taskId();
            assertThat(pusher.cancelPending(QueuedTopic.class, "order-1")).isEqualTo(2);
            conn.rollback();
            assertThat(sameTx).isPositive();
        }
        assertThat(state(id)).isEqualTo("ready");

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThat(ext.varde().on(conn).cancelPending(QueuedTopic.class, "order-1")).isEqualTo(1);
            conn.commit();
        }
        assertThat(state(id)).isEqualTo("cancelled");
    }

    @Test
    void leavesRunningAndRetryingTasksAlone() throws Exception {
        Varde varde = ext.varde();
        long retrying = varde.push(TaskDraft.of(WorkedTopic.class, "order-1", "fail")).taskId();
        awaitState(retrying, "scheduled");

        long running = varde.push(TaskDraft.of(WorkedTopic.class, "order-2", "block")).taskId();
        assertThat(blockStarted.await(5, TimeUnit.SECONDS)).isTrue();

        assertThat(varde.cancelPending(WorkedTopic.class, "order-1")).isZero();
        assertThat(varde.cancelPending(WorkedTopic.class, "order-2")).isZero();
        assertThat(state(retrying)).isEqualTo("scheduled");
        assertThat(state(running)).isEqualTo("active");

        releaseBlock.countDown();
        awaitState(running, "succeeded");
        assertThat(blockRuns.get()).isEqualTo(1);
    }

    private String state(long taskId) {
        return ext.varde().admin().find(taskId).orElseThrow().state();
    }

    private void awaitState(long taskId, String expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!expected.equals(state(taskId)) && System.nanoTime() < deadline) {
            Thread.sleep(15);
        }
        assertThat(state(taskId)).isEqualTo(expected);
    }
}
