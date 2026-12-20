package io.github.khopland.varde.junit;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/** Batches complete exactly once while workers finish members concurrently with pushes and seals. */
class BatchesConcurrencyTest {

    @VardeName("batch-conc-member")
    interface MemberTopic extends TopicHandler<String> {}

    @VardeName("batch-conc-done")
    interface DoneTopic extends TopicHandler<String> {}

    private final List<Task<String>> completions = new CopyOnWriteArrayList<>();
    private final CountDownLatch completed = new CountDownLatch(1);

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .defaultTopicOptions(o -> o.concurrency(8).batchSize(5))
        .handler((MemberTopic) _ -> Decision.success())
        .handler((DoneTopic) task -> {
            completions.add(task);
            completed.countDown();
            return Decision.success();
        }));

    private static List<TaskDraft<String>> chunk(long batchId, String prefix, int size) {
        List<TaskDraft<String>> drafts = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            drafts.add(TaskDraft.builder(MemberTopic.class, prefix + "-" + i).payload("x").batch(batchId).build());
        }
        return drafts;
    }

    @Test
    void chunksPushedFromManyThreadsWhileWorkersRunCompleteOnceAfterTheSeal() throws Exception {
        Varde varde = ext.varde();
        long batchId = varde.batches().create("conc").onComplete(DoneTopic.class, "conc-done", "p").open();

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
        long batchId = varde.batches().create("burst").onComplete(DoneTopic.class, "burst-done", "p").open();
        varde.pushAll(chunk(batchId, "burst", 400));
        assertThat(varde.batches().seal(batchId)).isTrue();

        assertThat(completed.await(30, TimeUnit.SECONDS)).isTrue();
        ext.tester().awaitIdle();
        assertThat(completions).hasSize(1);
        assertThat(completions.getFirst().batchSummary())
            .isEqualTo(new BatchSummary(batchId, "burst", 400, 400, 0, 0, 0, 0));
    }
}
