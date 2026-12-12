package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.TopicExtension;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code batchLinger}: a worker whose claim came back partly full waits for more tasks and claims once more,
 * so a trickle of pushes reaches a batch handler as one batch instead of several small ones.
 */
class BatchLingerTest {

    private static final TopicRef<String> LINGER = TopicRef.of("linger", String.class);
    private static final TopicRef<String> EAGER = TopicRef.of("eager", String.class);
    private static final TopicRef<String> GATED = TopicRef.of("linger-gated", String.class);

    private final List<List<String>> lingerBatches = new CopyOnWriteArrayList<>();
    private final List<List<String>> eagerBatches = new CopyOnWriteArrayList<>();
    private final List<List<String>> gatedBatches = new CopyOnWriteArrayList<>();
    private final List<String> gateLog = new CopyOnWriteArrayList<>();

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create().configure(b -> b
        .extension(new TopicExtension() {
            @Override
            public String name() {
                return "cap-3";
            }

            @Override
            public boolean appliesTo(String topic, TopicOptions options) {
                return topic.equals(GATED.name());
            }

            @Override
            public ClaimGate claimGate(String topic, TopicOptions options) {
                return new ClaimGate() {
                    @Override
                    public ClaimPermit beforeClaim(int maxTasks) {
                        gateLog.add("before(" + maxTasks + ")");
                        return ClaimPermit.allow(Math.min(maxTasks, 3));
                    }

                    @Override
                    public void afterClaim(int allowed, int claimed) {
                        gateLog.add("after(" + allowed + "," + claimed + ")");
                    }
                };
            }
        })
        .topicBatch(LINGER, options(Duration.ofSeconds(1)), tasks -> record(lingerBatches, tasks))
        .topicBatch(EAGER, options(Duration.ZERO), tasks -> record(eagerBatches, tasks))
        .topicBatch(GATED, options(Duration.ofSeconds(1)), tasks -> record(gatedBatches, tasks)));

    private static TopicOptions options(Duration linger) {
        return TopicOptions.builder()
            .concurrency(1)
            .batchSize(10)
            .pollInterval(Duration.ofMillis(20))
            .batchLinger(linger)
            .build();
    }

    private static Map<Long, Decision> record(List<List<String>> into, List<Task<String>> tasks) {
        List<String> ids = new ArrayList<>();
        for (var task : tasks) {
            ids.add(task.identifier());
        }
        into.add(ids);
        return Map.of();
    }

    private VardeEngine engine() {
        return (VardeEngine) ext.varde();
    }

    @Test
    void aTrickleOfPushesBecomesOneBatch() throws InterruptedException {
        trickle(LINGER, lingerBatches);

        ext.tester().drain(LINGER);

        assertThat(lingerBatches).containsExactly(List.of("t0", "t1", "t2", "t3", "t4"));
        assertThat(engine().testHooks().lingerTopUpCount(LINGER.name())).isEqualTo(4);
    }

    @Test
    void withoutLingerTheSameTrickleRunsAsItArrives() throws InterruptedException {
        trickle(EAGER, eagerBatches);

        ext.tester().drain(EAGER);

        assertThat(eagerBatches).hasSizeGreaterThan(1);
        assertThat(eagerBatches.getFirst()).containsExactly("t0");
    }

    @Test
    void aFullClaimRunsWithoutWaiting() {
        List<TaskDraft<String>> drafts = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            drafts.add(TaskDraft.of(LINGER, "f" + i, "x"));
        }
        long t0 = System.nanoTime();
        ext.varde().pushAll(drafts);

        ext.tester().drain(LINGER);

        assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofMillis(900));
        assertThat(lingerBatches).containsExactly(drafts.stream().map(TaskDraft::identifier).toList());
        assertThat(engine().testHooks().lingerTopUpCount(LINGER.name())).isZero();
    }

    @Test
    void theTopUpClaimGoesThroughTheClaimGates() throws InterruptedException {
        trickle(GATED, gatedBatches);

        VardeAdmin.TopicStats stats = ext.tester().drain(GATED);

        assertThat(stats).isEqualTo(new VardeAdmin.TopicStats(0, 0, 0, 0));
        // first claim: 1 ready of 3 allowed; top-up asks for the other 9 and the gate caps it at 3
        assertThat(gatedBatches.getFirst()).containsExactly("t0", "t1", "t2", "t3");
        assertThat(gateLog).containsSubsequence("before(10)", "after(3,1)", "before(9)", "after(3,3)");
    }

    @Test
    void stoppingCutsTheLingerShort() throws InterruptedException {
        ext.varde().push(TaskDraft.of(LINGER, "alone", "x"));
        awaitActive(LINGER, 1);

        long t0 = System.nanoTime();
        ext.varde().close();

        assertThat(Duration.ofNanos(System.nanoTime() - t0)).isLessThan(Duration.ofMillis(900));
        assertThat(lingerBatches).containsExactly(List.of("alone"));
    }

    @Test
    void rejectsANegativeLinger() {
        assertThatThrownBy(() -> TopicOptions.builder().batchLinger(Duration.ofMillis(-1)).build())
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("batchLinger");
        assertThat(TopicOptions.defaults().batchLinger()).isZero();
    }

    /** Pushes one task, waits until a worker claimed it (or already ran it), then pushes four more. */
    private void trickle(TopicRef<String> topic, List<List<String>> batches) throws InterruptedException {
        ext.varde().push(TaskDraft.of(topic, "t0", "x"));
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (batches.isEmpty() && ext.varde().admin().stats(topic).active() < 1) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("No claim on " + topic.name());
            }
            Thread.sleep(5);
        }
        Thread.sleep(50);
        List<TaskDraft<String>> more = new ArrayList<>();
        for (int i = 1; i <= 4; i++) {
            more.add(TaskDraft.of(topic, "t" + i, "x"));
        }
        ext.varde().pushAll(more);
    }

    private void awaitActive(TopicRef<String> topic, long count) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (ext.varde().admin().stats(topic).active() < count) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("No claim on " + topic.name());
            }
            Thread.sleep(5);
        }
    }
}
