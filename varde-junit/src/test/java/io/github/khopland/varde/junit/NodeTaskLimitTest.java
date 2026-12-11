package io.github.khopland.varde.junit;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.extension.NodeTaskLimit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@link NodeTaskLimit}: one cap over several topics' handlers, with free capacity going to higher priorities first. */
class NodeTaskLimitTest {

    @RegisterExtension
    final VardeExtension ext = VardeExtension.create();

    @Test
    void capsRunningTasksAcrossSingleAndBatchTopicsAndReleasesEveryPermit() throws Exception {
        TopicRef<String> a = TopicRef.of("limit-a", String.class);
        TopicRef<String> b = TopicRef.of("limit-b", String.class);
        TopicRef<String> batch = TopicRef.of("limit-batch", String.class);
        NodeTaskLimit limit = NodeTaskLimit.builder(3).build();

        AtomicInteger running = new AtomicInteger();
        AtomicInteger maxRunning = new AtomicInteger();
        AtomicInteger done = new AtomicInteger();
        TopicOptions options = TopicOptions.builder()
            .concurrency(4).batchSize(2).pollInterval(Duration.ofMillis(20)).build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .migrateSchema(false)
            .managePartitions(false)
            .nodeName("limit-node")
            .extension(limit)
            .topic(a, options, task -> work(running, maxRunning, done, 1))
            .topic(b, options, task -> work(running, maxRunning, done, 1))
            .topicBatch(batch, options, tasks -> {
                work(running, maxRunning, done, tasks.size());
                return Map.of();
            })
            .build()) {
            varde.start();
            for (int i = 0; i < 12; i++) {
                varde.push(TaskDraft.of(a, "a-" + i, "x"));
                varde.push(TaskDraft.of(b, "b-" + i, "x"));
                varde.push(TaskDraft.of(batch, "c-" + i, "x"));
            }
            awaitTrue(() -> done.get() == 36, Duration.ofSeconds(20));
            assertThat(maxRunning.get()).isBetween(1, 3);
            awaitTrue(() -> limit.inUse() == 0, Duration.ofSeconds(5));
            assertThat(varde.health().extensionDiagnostics().toString()).contains("0/3");
        }
    }

    @Test
    void freedCapacityGoesToTheWaitingHigherPriorityTopicFirst() throws Exception {
        TopicRef<String> blocker = TopicRef.of("limit-blocker", String.class);
        TopicRef<String> low = TopicRef.of("limit-low", String.class);
        TopicRef<String> high = TopicRef.of("limit-high", String.class);
        // Long waiting timeout: "high" keeps "low" back for as long as it is turned away
        NodeTaskLimit limit = NodeTaskLimit.builder(1)
            .priority(high, 10)
            .priority(low, -10)
            .retryInterval(Duration.ofMillis(200))
            .waitingTimeout(Duration.ofSeconds(60))
            .build();

        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        List<String> started = new CopyOnWriteArrayList<>();
        TopicOptions options = TopicOptions.builder()
            .concurrency(1).batchSize(1).pollInterval(Duration.ofMillis(20)).build();

        try (Varde varde = Varde.builder(ext.dataSource())
            .migrateSchema(false)
            .managePartitions(false)
            .nodeName("priority-node")
            .extension(limit)
            .topic(blocker, options, task -> {
                blockerStarted.countDown();
                releaseBlocker.await(10, TimeUnit.SECONDS);
                return Decision.success();
            })
            .topic(low, options, task -> {
                started.add(task.identifier());
                return Decision.success();
            })
            .topic(high, options, task -> {
                started.add(task.identifier());
                return Decision.success();
            })
            .build()) {
            varde.start();
            varde.push(TaskDraft.of(blocker, "block", "x"));
            assertThat(blockerStarted.await(10, TimeUnit.SECONDS)).isTrue();

            varde.push(TaskDraft.of(low, "low-1", "x"));
            varde.push(TaskDraft.of(high, "high-1", "x"));
            awaitTrue(() -> {
                String waiting = limit.diagnostics().getOrDefault("waiting", "");
                return waiting.contains(low.name()) && waiting.contains(high.name());
            }, Duration.ofSeconds(10));
            assertThat(started).isEmpty();

            releaseBlocker.countDown();
            awaitTrue(() -> started.size() == 2, Duration.ofSeconds(10));
            assertThat(started).containsExactly("high-1", "low-1");
            awaitTrue(() -> limit.inUse() == 0, Duration.ofSeconds(5));
        }
    }

    @Test
    void builderRejectsBadSettings() {
        assertThatThrownBy(() -> NodeTaskLimit.builder(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> NodeTaskLimit.builder(1)
            .retryInterval(Duration.ofSeconds(5)).waitingTimeout(Duration.ofSeconds(5)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(NodeTaskLimit.builder(4).priority("p", 3).build().priority("p")).isEqualTo(3);
        assertThat(NodeTaskLimit.builder(4).build().priority("other")).isZero();
    }

    private static Decision work(AtomicInteger running, AtomicInteger maxRunning, AtomicInteger done, int n)
            throws InterruptedException {
        int now = running.addAndGet(n);
        maxRunning.accumulateAndGet(now, Math::max);
        Thread.sleep(15);
        running.addAndGet(-n);
        done.addAndGet(n);
        return Decision.success();
    }

    private static void awaitTrue(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && !condition.getAsBoolean()) {
            Thread.sleep(20);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
