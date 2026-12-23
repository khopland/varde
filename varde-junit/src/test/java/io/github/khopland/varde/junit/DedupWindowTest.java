package io.github.khopland.varde.junit;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.engine.VardeEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code dedupKey(key, window)}: at most one task per key and window, even after the first task has finished. */
class DedupWindowTest {

    private static final Duration WINDOW = Duration.ofMinutes(10);

    @VardeName("dw-worked")
    interface WorkedTopic extends TopicHandler<String> {}

    @VardeName("dw-forgotten")
    interface ForgottenTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.succeededRetentionDays(0);
        }
    }

    @VardeName("dw-retired")
    interface RetiredTopic extends TopicSpec<String> {}

    private final AtomicInteger runs = new AtomicInteger();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().manualProcessing().configure(b -> b
        .handler((WorkedTopic) _ -> {
            runs.incrementAndGet();
            return Decision.success();
        })
        .handler((ForgottenTopic) _ -> Decision.success()));

    private static TaskDraft<String> windowed(String identifier, String key) {
        return TaskDraft.builder(WorkedTopic.class, identifier).payload(identifier).dedupKey(key, WINDOW).build();
    }

    @Test
    void dropsDuplicatesWhileQueuedAndAfterTheFirstTaskSucceeded() {
        Varde varde = ext.varde();
        PushResult first = varde.push(windowed("a", "report-1"));
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);

        PushResult whileQueued = varde.push(windowed("b", "report-1"));
        assertThat(whileQueued.status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(whileQueued.taskId()).isEqualTo(first.taskId());

        ext.tester().drain(WorkedTopic.class);
        assertThat(runs).hasValue(1);

        PushResult afterSuccess = varde.push(windowed("c", "report-1"));
        assertThat(afterSuccess.status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(afterSuccess.taskId()).isEqualTo(first.taskId());

        // Another key has its own window
        assertThat(varde.push(windowed("d", "report-2")).status()).isEqualTo(PushResult.Status.ENQUEUED);
        ext.tester().drain(WorkedTopic.class);
        assertThat(runs).hasValue(2);
    }

    @Test
    void acceptsTheKeyAgainOnceTheWindowHasEnded() {
        Varde varde = ext.varde();
        long first = varde.push(windowed("a", "k")).taskId();
        ext.tester().drain(WorkedTopic.class);

        ext.tester().advanceClock(WINDOW.minusSeconds(1));
        assertThat(varde.push(windowed("b", "k")).status()).isEqualTo(PushResult.Status.DEDUPLICATED);

        ext.tester().advanceClock(Duration.ofSeconds(1));
        PushResult next = varde.push(windowed("c", "k"));
        assertThat(next.status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(next.taskId()).isNotEqualTo(first);

        // The new task starts a new window
        assertThat(varde.push(windowed("d", "k")).taskId()).isEqualTo(next.taskId());
    }

    @Test
    void aQueuedTaskKeepsDeduplicatingAfterItsWindowEnded() {
        Varde varde = ext.varde();
        long first = varde.push(windowed("a", "k")).taskId();
        ext.tester().advanceClock(WINDOW.plusSeconds(1));

        PushResult again = varde.push(windowed("b", "k"));
        assertThat(again.status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(again.taskId()).isEqualTo(first);

        ext.tester().drain(WorkedTopic.class);
        assertThat(varde.push(windowed("c", "k")).status()).isEqualTo(PushResult.Status.ENQUEUED);
    }

    @Test
    void pushAllDeduplicatesWithinTheBatchAndAgainstEarlierWindows() {
        Varde varde = ext.varde();
        long earlier = varde.push(windowed("a", "k1")).taskId();
        ext.tester().drain(WorkedTopic.class);

        List<PushResult> results = varde.pushAll(List.of(
            windowed("b", "k1"),
            windowed("c", "k2"),
            windowed("d", "k2"),
            TaskDraft.of(WorkedTopic.class, "plain", "plain")));
        assertThat(results).extracting(PushResult::status).containsExactly(
            PushResult.Status.DEDUPLICATED, PushResult.Status.ENQUEUED,
            PushResult.Status.DEDUPLICATED, PushResult.Status.ENQUEUED);
        assertThat(results.get(0).taskId()).isEqualTo(earlier);
        assertThat(results.get(2).taskId()).isEqualTo(results.get(1).taskId());
    }

    @Test
    void aRolledBackPushLeavesTheKeyFree() throws Exception {
        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThat(ext.varde().on(conn).push(windowed("a", "k")).status()).isEqualTo(PushResult.Status.ENQUEUED);
            conn.rollback();
        }
        assertThat(windowRows()).isZero();
        assertThat(ext.varde().push(windowed("b", "k")).status()).isEqualTo(PushResult.Status.ENQUEUED);

        try (Connection conn = ext.dataSource().getConnection()) {
            conn.setAutoCommit(false);
            assertThat(ext.varde().on(conn).pushAll(List.of(windowed("c", "k"), windowed("d", "k2"))))
                .extracting(PushResult::status)
                .containsExactly(PushResult.Status.DEDUPLICATED, PushResult.Status.ENQUEUED);
            conn.commit();
        }
        assertThat(windowRows()).isEqualTo(2);
    }

    @Test
    void plainDedupKeysEndWithTheirTask() {
        Varde varde = ext.varde();
        varde.push(TaskDraft.builder(WorkedTopic.class, "a").payload("a").dedupKey("k").build());
        assertThat(varde.push(TaskDraft.builder(WorkedTopic.class, "b").payload("b").dedupKey("k").build()).status())
            .isEqualTo(PushResult.Status.DEDUPLICATED);
        ext.tester().drain(WorkedTopic.class);
        assertThat(varde.push(TaskDraft.builder(WorkedTopic.class, "c").payload("c").dedupKey("k").build()).status())
            .isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(windowRows()).isZero();

        // A windowed push waits behind a queued plain task of the same key, without taking the window
        assertThat(varde.push(windowed("d", "k")).status()).isEqualTo(PushResult.Status.DEDUPLICATED);
        assertThat(windowRows()).isZero();
    }

    @Test
    void housekeepingPrunesEndedWindows() {
        Varde varde = ext.varde();
        varde.push(TaskDraft.builder(ForgottenTopic.class, "a").payload("a").dedupKey("k1", WINDOW).build());
        varde.push(TaskDraft.builder(ForgottenTopic.class, "b").payload("b").dedupKey("k2", WINDOW.multipliedBy(3)).build());
        ext.tester().drain(ForgottenTopic.class);
        assertThat(varde.push(TaskDraft.builder(ForgottenTopic.class, "c").payload("c").dedupKey("k1", WINDOW).build()).status())
            .isEqualTo(PushResult.Status.DEDUPLICATED);
        VardeEngine engine = (VardeEngine) varde;

        engine.purgeOnce();
        assertThat(windowRows()).isEqualTo(2);
        ext.tester().advanceClock(WINDOW);
        engine.purgeOnce();
        assertThat(windowRows()).isEqualTo(1);
        ext.tester().advanceClock(WINDOW.multipliedBy(2));
        engine.purgeOnce();
        assertThat(windowRows()).isZero();
    }

    @Test
    void deletingATopicDeletesItsWindows() {
        ext.varde().push(TaskDraft.builder(RetiredTopic.class, "a").payload("a").dedupKey("k", WINDOW).build());
        assertThat(ext.varde().cancelPending(RetiredTopic.class, "a")).isEqualTo(1);
        assertThat(windowRows()).isEqualTo(1);
        assertThat(ext.varde().admin().topic(RetiredTopic.class).delete()).isPresent();
        assertThat(windowRows()).isZero();
    }

    @Test
    void rejectsBlankKeysAndNonPositiveWindows() {
        TaskDraft.Builder<String> b = TaskDraft.builder(WorkedTopic.class, "a");
        assertThatThrownBy(() -> b.dedupKey(" ", WINDOW)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> b.dedupKey("k", Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> b.dedupKey("k", Duration.ofSeconds(-1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TaskDraft.builder(WorkedTopic.class, "a").dedupKey("k", WINDOW).coalesce().build())
            .isInstanceOf(IllegalArgumentException.class);

        TaskDraft<String> cleared = b.dedupKey("k", WINDOW).dedupKey("k").build();
        assertThat(cleared.dedupWindow()).isNull();
        assertThat(b.dedupKey("k", WINDOW).build().toBuilder().build().dedupWindow()).isEqualTo(WINDOW);
    }

    @Test
    void pushAllPreservesOrderAcrossPlainAndWindowedDedupForSameKey() {
        Varde varde = ext.varde();
        List<PushResult> results = varde.pushAll(List.of(
            TaskDraft.builder(WorkedTopic.class, "id1").payload("a").dedupKey("k1").build(),
            TaskDraft.builder(WorkedTopic.class, "id2").payload("b").dedupKey("k2", WINDOW).build(),
            TaskDraft.builder(WorkedTopic.class, "id3").payload("c").dedupKey("k1", WINDOW).build(),
            TaskDraft.builder(WorkedTopic.class, "id4").payload("d").dedupKey("k2").build()
        ));
        assertThat(results.get(0).status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(results.get(1).status()).isEqualTo(PushResult.Status.ENQUEUED);
        assertThat(results.get(2)).isEqualTo(new PushResult(results.get(0).taskId(), PushResult.Status.DEDUPLICATED));
        assertThat(results.get(3)).isEqualTo(new PushResult(results.get(1).taskId(), PushResult.Status.DEDUPLICATED));

        ext.tester().drain(WorkedTopic.class);
        // k2's window was claimed by id2, so another windowed push for k2 is deduplicated against id2
        PushResult after = varde.push(windowed("id5", "k2"));
        assertThat(after).isEqualTo(new PushResult(results.get(1).taskId(), PushResult.Status.DEDUPLICATED));
    }

    @Test
    void concurrentReclaimOfExpiredWindowReturnsNewWinnersTaskId() throws Exception {
        Varde varde = ext.varde();
        PushResult first = varde.push(windowed("initial", "race-expired"));
        assertThat(first.status()).isEqualTo(PushResult.Status.ENQUEUED);
        ext.tester().drain(WorkedTopic.class);
        ext.tester().advanceClock(WINDOW);

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            CyclicBarrier start = new CyclicBarrier(threads);
            List<Future<PushResult>> futures = new ArrayList<>(threads);
            for (int i = 0; i < threads; i++) {
                String ident = "reclaim-" + i;
                futures.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return varde.push(windowed(ident, "race-expired"));
                }));
            }
            List<PushResult> results = new ArrayList<>(threads);
            for (Future<PushResult> f : futures) {
                results.add(f.get(30, TimeUnit.SECONDS));
            }
            List<PushResult> enqueued = results.stream()
                .filter(r -> r.status() == PushResult.Status.ENQUEUED).toList();
            assertThat(enqueued).hasSize(1);
            long winnerId = enqueued.getFirst().taskId();
            assertThat(winnerId).isNotEqualTo(first.taskId());
            for (PushResult r : results) {
                assertThat(r.taskId()).isEqualTo(winnerId);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void concurrentPlainAndWindowedDedupNeverLeavesPhantomWindow() throws Exception {
        Varde varde = ext.varde();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 20; round++) {
                String key = "race-plain-win-" + round;
                CyclicBarrier start = new CyclicBarrier(2);
                Future<PushResult> plainFuture = pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return varde.push(TaskDraft.builder(WorkedTopic.class, "plain-" + key)
                        .payload("p").dedupKey(key).build());
                });
                Future<PushResult> winFuture = pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return varde.push(windowed("win-" + key, key));
                });
                PushResult plainRes = plainFuture.get(30, TimeUnit.SECONDS);
                PushResult winRes = winFuture.get(30, TimeUnit.SECONDS);
                assertThat(List.of(plainRes.status(), winRes.status()))
                    .containsExactlyInAnyOrder(PushResult.Status.ENQUEUED, PushResult.Status.DEDUPLICATED);

                ext.tester().drain(WorkedTopic.class);
                if (plainRes.status() == PushResult.Status.ENQUEUED) {
                    // Plain push won: no phantom window row may remain for the dropped windowed push
                    assertThat(winRes.taskId()).isEqualTo(plainRes.taskId());
                    PushResult next = varde.push(windowed("after-" + key, key));
                    assertThat(next.status()).isEqualTo(PushResult.Status.ENQUEUED);
                    ext.tester().drain(WorkedTopic.class);
                } else {
                    assertThat(plainRes.taskId()).isEqualTo(winRes.taskId());
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private int windowRows() {
        try (Connection conn = ext.dataSource().getConnection();
             PreparedStatement ps = conn.prepareStatement("""
                 SELECT (SELECT count(*) FROM varde.run_queue WHERE dedup_until IS NOT NULL)
                     + (SELECT count(*) FROM varde.task_outcome WHERE dedup_until IS NOT NULL)
                 """);
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
