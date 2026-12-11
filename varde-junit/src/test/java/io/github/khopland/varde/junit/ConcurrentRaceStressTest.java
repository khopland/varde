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
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Fast multi-threaded stress tests targeting real concurrent engine &amp; MVCC boundaries that
 * single-threaded state-machine tests cannot exercise: pause+push vs. active polling, rapid
 * simulated clock advances vs. heartbeats/housekeeping, and concurrent cancel vs. workers.
 */
class ConcurrentRaceStressTest {

    private static final TopicRef<String> PAUSE_FIFO = TopicRef.of("race-pause-fifo", String.class);
    private static final TopicRef<String> PAUSE_SINGULAR = TopicRef.of("race-pause-singular", String.class);
    private static final TopicRef<String> CLOCK_DELAYED = TopicRef.of("race-clock-delayed", String.class);
    private static final TopicRef<String> CANCEL_RACE = TopicRef.of("race-cancel", String.class);

    private final Set<String> fifoHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> singularHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> delayedHandled = ConcurrentHashMap.newKeySet();
    private final Set<String> cancelHandled = ConcurrentHashMap.newKeySet();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .heartbeatInterval(Duration.ofMillis(100))
        .nodeLease(Duration.ofSeconds(2))
        .topic(PAUSE_FIFO, TopicOptions.builder()
            .concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10)).build(), task -> {
            fifoHandled.add(task.identifier());
            return Decision.success();
        })
        .topic(PAUSE_SINGULAR, TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10)).build(), task -> {
            singularHandled.add(task.identifier());
            return Decision.success();
        })
        .topic(CLOCK_DELAYED, TopicOptions.builder()
            .concurrency(2).batchSize(2).pollInterval(Duration.ofMillis(20)).build(), task -> {
            delayedHandled.add(task.identifier());
            return Decision.success();
        })
        .topic(CANCEL_RACE, TopicOptions.builder()
            .concurrency(4).batchSize(1).pollInterval(Duration.ofMillis(10)).build(), task -> {
            cancelHandled.add(task.identifier());
            return Decision.success();
        })
    );

    @Test
    void pauseThenPushNeverClaimsTaskUnderActivePolling() throws Exception {
        for (int i = 0; i < 15; i++) {
            String fifoId = "pf-" + i;
            ext.varde().admin().pause(PAUSE_FIFO);
            ext.varde().push(TaskDraft.of(PAUSE_FIFO, fifoId, "v"));
            Thread.sleep(15);
            assertThat(fifoHandled).doesNotContain(fifoId);
            assertThat(ext.varde().admin().stats(PAUSE_FIFO).ready()).isEqualTo(1);
            ext.varde().admin().resume(PAUSE_FIFO);
            ext.awaitIdle(PAUSE_FIFO, Duration.ofSeconds(5));
            assertThat(fifoHandled).contains(fifoId);

            String singId = "ps-" + i;
            ext.varde().admin().pause(PAUSE_SINGULAR);
            ext.varde().push(TaskDraft.of(PAUSE_SINGULAR, singId, "v"));
            Thread.sleep(15);
            assertThat(singularHandled).doesNotContain(singId);
            assertThat(ext.varde().admin().stats(PAUSE_SINGULAR).ready()).isEqualTo(1);
            ext.varde().admin().resume(PAUSE_SINGULAR);
            ext.awaitIdle(PAUSE_SINGULAR, Duration.ofSeconds(5));
            assertThat(singularHandled).contains(singId);
        }
    }

    @Test
    void rapidAdvanceClockNeverFencesNodeOrDropsDueTasks() {
        for (int i = 0; i < 20; i++) {
            String id = "clk-" + i;
            ext.varde().push(TaskDraft.builder(CLOCK_DELAYED, id)
                .payload("v")
                .delay(Duration.ofMinutes(5))
                .build());
            ext.advanceClock(Duration.ofMinutes(6));
            ext.awaitIdle(CLOCK_DELAYED, Duration.ofSeconds(5));
            assertThat(ext.varde().isHealthy()).isTrue();
            assertThat(delayedHandled).contains(id);
        }
        assertThat(ext.varde().admin().stats(CLOCK_DELAYED))
            .isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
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
                ext.varde().cancelPending(CANCEL_RACE, "c-" + i);
            }
        });

        for (int i = 0; i < total; i++) {
            PushResult res = ext.varde().push(TaskDraft.of(CANCEL_RACE, "c-" + i, "v"));
            ids.add(res.taskId());
            if (i == 0) {
                startCancel.countDown();
            }
        }
        canceller.join(10_000);
        assertThat(canceller.isAlive()).isFalse();

        ext.awaitIdle(CANCEL_RACE, Duration.ofSeconds(10));
        assertThat(ext.varde().admin().stats(CANCEL_RACE))
            .isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
        assertThat(ext.varde().admin().deadLetters(CANCEL_RACE, 10)).isEmpty();

        List<VardeAdmin.CompletedTask> outcomes = ext.varde().admin().recentOutcomes(CANCEL_RACE, total + 10);
        assertThat(outcomes).hasSize(total);
        assertThat(outcomes).allSatisfy(o ->
            assertThat(o.outcome()).isIn(VardeAdmin.Outcome.SUCCEEDED, VardeAdmin.Outcome.CANCELLED));
        assertThat(ids).hasSize(total);
    }
}
