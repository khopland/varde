package io.github.khopland.varde.junit;


import io.github.khopland.varde.TopicRef;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Batches complete exactly once while workers finish members concurrently with pushes and seals. */
class BatchesConcurrencyTest {

    static final TopicRef<String> MEMBER_TOPIC = TopicRef.of("batch-conc-member", String.class);

    static final TopicRef<String> DONE_TOPIC = TopicRef.of("batch-conc-done", String.class);

    private final List<Task<String>> completions = new CopyOnWriteArrayList<>();
    private final CountDownLatch completed = new CountDownLatch(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .defaultTopicOptions(o -> o.concurrency(8).batchSize(5))
        .topic(MEMBER_TOPIC, _ -> Decision.success())
        .topic(DONE_TOPIC, task -> {
            completions.add(task);
            completed.countDown();
            return Decision.success();
        }));

    private static List<TaskDraft<String>> chunk(long batchId, String prefix, int size) {
        List<TaskDraft<String>> drafts = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            drafts.add(TaskDraft.builder(MEMBER_TOPIC, prefix + "-" + i).payload("x").batch(batchId).build());
        }
        return drafts;
    }

    @Test
    void chunksPushedFromManyThreadsWhileWorkersRunCompleteOnceAfterTheSeal() throws Exception {
        Varde varde = ext.varde();
        long batchId = varde.batches().create("conc").onComplete(DONE_TOPIC, "conc-done", "p").open();

        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> pushes = new ArrayList<>();
            for (int t = 0; t < 3; t++) {
                String prefix = "t" + t;
                pushes.add(pool.submit(() -> {
                    varde.pushAll(chunk(batchId, prefix + "a", 100));
                    varde.pushAll(chunk(batchId, prefix + "b", 100));
                }));
            }
            for (Future<?> f : pushes) {
                f.get(30, TimeUnit.SECONDS);
            }

            // Four sealers race; exactly one seals
            CyclicBarrier start = new CyclicBarrier(4);
            List<Future<Boolean>> seals = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                seals.add(pool.submit(() -> {
                    start.await();
                    return varde.batches().seal(batchId);
                }));
            }
            int sealedBy = 0;
            for (Future<Boolean> f : seals) {
                if (f.get(30, TimeUnit.SECONDS)) {
                    sealedBy++;
                }
            }
            assertThat(sealedBy).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        assertThat(completed.await(30, TimeUnit.SECONDS)).isTrue();
        ext.tester().awaitIdle();
        assertThat(completions).hasSize(1);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "conc", 600, 600, 0, 0, 0, 0));
        BatchInfo info = varde.batches().get(batchId).orElseThrow();
        assertThat(info.state()).isEqualTo(BatchInfo.State.COMPLETED);
        assertThat(info.pending()).isZero();
    }

    @Test
    void membersFinishingConcurrentlyAfterTheSealCompleteOnce() throws Exception {
        Varde varde = ext.varde();
        long batchId = varde.batches().create("burst").onComplete(DONE_TOPIC, "burst-done", "p").open();
        varde.pushAll(chunk(batchId, "burst", 400));
        assertThat(varde.batches().seal(batchId)).isTrue();

        assertThat(completed.await(30, TimeUnit.SECONDS)).isTrue();
        ext.tester().awaitIdle();
        assertThat(completions).hasSize(1);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "burst", 400, 400, 0, 0, 0, 0));
    }

    @Test
    void cancelRacingWithActiveWorkersDoesNotDeadlock() {
        Varde varde = ext.varde();
        for (int round = 0; round < 5; round++) {
            long batchId = varde.batches().create("cancel-race-" + round)
                .onComplete(DONE_TOPIC, "cancel-done-" + round, "p").open();
            varde.pushAll(chunk(batchId, "cr-" + round, 300));
            varde.batches().seal(batchId);
            // Cancel while workers are actively completing members of this batch
            varde.batches().cancel(batchId);
            ext.tester().awaitIdle();

            BatchInfo info = varde.batches().get(batchId).orElseThrow();
            assertThat(info.state()).isIn(BatchInfo.State.CANCELLED, BatchInfo.State.COMPLETED);
            assertThat(info.pending()).isZero();
            assertThat(info.succeeded() + info.cancelled()).isEqualTo(info.total());
        }
    }

    @Test
    void concurrentOpenOrGetOnSameKeyReturnsSingleBatchId() throws Exception {
        Varde varde = ext.varde();
        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int round = 0; round < 5; round++) {
                String key = "race-open-or-get-" + round;
                CyclicBarrier start = new CyclicBarrier(threads);
                List<Future<Long>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    int idx = t;
                    futures.add(pool.submit(() -> {
                        start.await();
                        return varde.batches().create("race-" + idx)
                            .key(key)
                            .onComplete(DONE_TOPIC, key + "-done", "p")
                            .openOrGet();
                    }));
                }
                Set<Long> ids = new HashSet<>();
                for (Future<Long> f : futures) {
                    ids.add(f.get(30, TimeUnit.SECONDS));
                }
                assertThat(ids).hasSize(1);
                long winner = ids.iterator().next();
                assertThat(varde.batches().findByKey(key)).isPresent()
                    .get().extracting(BatchInfo::batchId).isEqualTo(winner);

                // Concurrent cancelByKey: exactly one wins
                CyclicBarrier cancelStart = new CyclicBarrier(threads);
                List<Future<Boolean>> cancels = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    cancels.add(pool.submit(() -> {
                        cancelStart.await();
                        return varde.batches().cancelByKey(key);
                    }));
                }
                int cancelled = 0;
                for (Future<Boolean> f : cancels) {
                    if (f.get(30, TimeUnit.SECONDS)) {
                        cancelled++;
                    }
                }
                assertThat(cancelled).isEqualTo(1);
                assertThat(varde.batches().findByKey(key)).isEmpty();
            }

            // Concurrent open() on same key: exactly one succeeds, others fail with IllegalStateException
            CyclicBarrier openStart = new CyclicBarrier(threads);
            List<Future<Long>> opens = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                opens.add(pool.submit(() -> {
                    openStart.await();
                    return varde.batches().create("strict-open").key("race-open-strict").open();
                }));
            }
            int succeeded = 0;
            int conflicts = 0;
            for (Future<Long> f : opens) {
                try {
                    f.get(30, TimeUnit.SECONDS);
                    succeeded++;
                } catch (ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(IllegalStateException.class);
                    conflicts++;
                }
            }
            assertThat(succeeded).isEqualTo(1);
            assertThat(conflicts).isEqualTo(threads - 1);
            assertThat(varde.batches().cancelByKey("race-open-strict")).isTrue();
        } finally {
            pool.shutdownNow();
        }
    }
}
