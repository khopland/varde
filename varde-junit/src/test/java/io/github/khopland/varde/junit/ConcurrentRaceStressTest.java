package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeName;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fast multi-threaded stress tests targeting real concurrent engine &amp; MVCC boundaries that
 * single-threaded state-machine tests cannot exercise: pause+push vs. active polling, rapid
 * simulated clock advances vs. heartbeats/housekeeping, and concurrent cancel vs. workers.
 */
class ConcurrentRaceStressTest {

    @VardeName("race-pause-fifo")
    interface PauseFifoTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10));
        }
    }

    @VardeName("race-pause-singular")
    interface PauseSingularTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.ordering(Ordering.SINGULAR)
                .concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10));
        }
    }

    @VardeName("race-clock-delayed")
    interface ClockDelayedTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(2).batchSize(2).pollInterval(Duration.ofMillis(20));
        }
    }

    @VardeName("race-cancel")
    interface CancelRaceTopic extends TopicHandler<String> {
        @Override
        default void configure(TopicOptions.Builder o) {
            o.concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10));
        }
    }

    private final Set<String> fifoHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> singularHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> delayedHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> cancelHandled = ConcurrentHashMap.newKeySet();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(100))
        .nodeLease(Duration.ofSeconds(2))
        .handler((PauseFifoTopic) task -> {
            fifoHandled.add(task.identifier());
            return Decision.success();
        })
        .handler((PauseSingularTopic) task -> {
            singularHandled.add(task.identifier());
            return Decision.success();
        })
        .handler((ClockDelayedTopic) task -> {
            delayedHandled.add(task.identifier());
            return Decision.success();
        })
        .handler((CancelRaceTopic) task -> {
            cancelHandled.add(task.identifier());
            return Decision.success();
        })
    );

    @Test
    void pauseThenPushNeverClaimsTaskUnderActivePolling() throws Exception {
        for (int i = 0; i < 15; i++) {
            String fifoId = "pf-" + i;
            ext.varde().admin().topic(PauseFifoTopic.class).pause();
            ext.varde().push(TaskDraft.of(PauseFifoTopic.class, fifoId, "v"));
            Thread.sleep(15);
            assertThat(fifoHandled).doesNotContain(fifoId);
            assertThat(ext.varde().admin().topic(PauseFifoTopic.class).stats().ready()).isEqualTo(1);
            ext.varde().admin().topic(PauseFifoTopic.class).resume();
            ext.awaitIdle(PauseFifoTopic.class, Duration.ofSeconds(5));
            assertThat(fifoHandled).contains(fifoId);

            String singId = "ps-" + i;
            ext.varde().admin().topic(PauseSingularTopic.class).pause();
            ext.varde().push(TaskDraft.of(PauseSingularTopic.class, singId, "v"));
            Thread.sleep(15);
            assertThat(singularHandled).doesNotContain(singId);
            assertThat(ext.varde().admin().topic(PauseSingularTopic.class).stats().ready()).isEqualTo(1);
            ext.varde().admin().topic(PauseSingularTopic.class).resume();
            ext.awaitIdle(PauseSingularTopic.class, Duration.ofSeconds(5));
            assertThat(singularHandled).contains(singId);
        }
    }

    @Test
    void rapidAdvanceClockNeverFencesNodeOrDropsDueTasks() {
        for (int i = 0; i < 20; i++) {
            String id = "clk-" + i;
            ext.varde().push(TaskDraft.builder(ClockDelayedTopic.class, id)
                .payload("v")
                .delay(Duration.ofMinutes(5))
                .build());
            ext.advanceClock(Duration.ofMinutes(6));
            ext.awaitIdle(ClockDelayedTopic.class, Duration.ofSeconds(5));
            assertThat(ext.varde().isHealthy()).isTrue();
            assertThat(delayedHandled).contains(id);
        }
        assertThat(ext.varde().admin().topic(ClockDelayedTopic.class).stats())
            .isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
    }

    @Test
    void concurrentCancelAndWorkersReachValidTerminalOutcomes() throws Exception {
        int total = 40;
        List<Long> ids = new ArrayList<>(total);
        CountDownLatch startCancel = new CountDownLatch(1);

        Thread canceller = Thread.ofVirtual().start(() -> {
            try {
                startCancel.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            for (int i = 0; i < total; i += 2) {
                ext.varde().cancelPending(CancelRaceTopic.class, "c-" + i);
            }
        });

        for (int i = 0; i < total; i++) {
            PushResult res = ext.varde().push(TaskDraft.of(CancelRaceTopic.class, "c-" + i, "v"));
            ids.add(res.taskId());
            if (i == 0) {
                startCancel.countDown();
            }
        }
        canceller.join(10_000);
        assertThat(canceller.isAlive()).isFalse();

        ext.awaitIdle(CancelRaceTopic.class, Duration.ofSeconds(10));
        assertThat(ext.varde().admin().topic(CancelRaceTopic.class).stats())
            .isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0, 0));
        assertThat(ext.varde().admin().topic(CancelRaceTopic.class).deadLetters(10)).isEmpty();

        List<VardeAdmin.CompletedTask> outcomes = ext.varde().admin().topic(CancelRaceTopic.class).recentOutcomes(total + 10);
        assertThat(outcomes).hasSize(total);
        assertThat(outcomes).allSatisfy(o ->
            assertThat(o.outcome()).isIn(VardeAdmin.Outcome.SUCCEEDED, VardeAdmin.Outcome.CANCELLED));
        assertThat(ids).hasSize(total);
    }
}
