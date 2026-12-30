package io.github.khopland.varde.micrometer;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class VardeQueueMetricsTest {

    @Test
    void gaugeReadsNeverBlockWhileBackgroundRefreshIsInFlight() throws Exception {
        CountDownLatch enteredSecondRefresh = new CountDownLatch(1);
        CountDownLatch releaseSecondRefresh = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        VardeAdmin admin = fakeAdmin(
            () -> {
                int call = calls.incrementAndGet();
                if (call == 2) {
                    enteredSecondRefresh.countDown();
                    try {
                        releaseSecondRefresh.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return List.of(snapshot("orders", call == 1 ? 4 : 9));
            },
            List::of,
            new AtomicReference<>()
        );
        Varde varde = fakeVarde(() -> true, admin);

        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        try (VardeQueueMetrics metrics = VardeQueueMetrics.builder(varde)
            .refreshInterval(Duration.ofMillis(20))
            .build()) {
            metrics.bindTo(reg);
            assertThat(reg.get(VardeQueueMetrics.TASKS)
                .tag("topic", "orders").tag("state", "ready").gauge().value()).isEqualTo(4.0);

            // Wait for the background daemon thread to enter the slow second refresh
            assertThat(enteredSecondRefresh.await(5, TimeUnit.SECONDS)).isTrue();

            // Scraping gauges while the DB query is stalled returns the cached snapshot without blocking
            assertThat(reg.get(VardeQueueMetrics.TOPICS).gauge().value()).isEqualTo(1.0);
            assertThat(reg.get(VardeQueueMetrics.TASKS)
                .tag("topic", "orders").tag("state", "ready").gauge().value()).isEqualTo(4.0);

            releaseSecondRefresh.countDown();
        }
    }

    @Test
    void backgroundSchedulerRefreshesOnDaemonThreadOnceEngineStarts() throws Exception {
        AtomicBoolean running = new AtomicBoolean(false);
        CountDownLatch refreshed = new CountDownLatch(1);
        AtomicReference<String> refreshThreadName = new AtomicReference<>();
        AtomicBoolean refreshThreadDaemon = new AtomicBoolean();
        AtomicReference<Duration> appliedTimeout = new AtomicReference<>();

        VardeAdmin admin = fakeAdmin(
            () -> {
                refreshThreadName.set(Thread.currentThread().getName());
                refreshThreadDaemon.set(Thread.currentThread().isDaemon());
                refreshed.countDown();
                return List.of(snapshot("payments", 7));
            },
            () -> List.of(new VardeAdmin.IndexStats("run_queue_pkey", 4096L, 0.02, true)),
            appliedTimeout
        );
        Varde varde = fakeVarde(running::get, admin);

        SimpleMeterRegistry reg1 = new SimpleMeterRegistry();
        SimpleMeterRegistry reg2 = new SimpleMeterRegistry();
        try (VardeQueueMetrics metrics = VardeQueueMetrics.builder(varde)
            .refreshInterval(Duration.ofMillis(25))
            .queryTimeout(Duration.ofSeconds(3))
            .build()) {
            metrics.bindTo(reg1);
            metrics.bindTo(reg2);
            // Not running during bindTo: no DB query yet
            assertThat(reg1.get(VardeQueueMetrics.TOPICS).gauge().value()).isEqualTo(0.0);

            running.set(true);
            assertThat(refreshed.await(10, TimeUnit.SECONDS)).isTrue();
            // Wait until both registries have both topic and index gauges registered
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (reg2.find(VardeQueueMetrics.INDEX_SIZE_BYTES).tag("index", "run_queue_pkey").gauge() == null
                && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }

            assertThat(refreshThreadName.get()).isEqualTo("varde-queue-metrics");
            assertThat(refreshThreadDaemon.get()).isTrue();
            assertThat(appliedTimeout.get()).isEqualTo(Duration.ofSeconds(3));
            assertThat(reg1.get(VardeQueueMetrics.TASKS)
                .tag("topic", "payments").tag("state", "ready").gauge().value()).isEqualTo(7.0);
            assertThat(reg2.get(VardeQueueMetrics.TASKS)
                .tag("topic", "payments").tag("state", "ready").gauge().value()).isEqualTo(7.0);
            assertThat(reg1.get(VardeQueueMetrics.INDEX_SIZE_BYTES)
                .tag("index", "run_queue_pkey").gauge().value()).isEqualTo(4096.0);
        }
    }

    @Test
    void adaptiveBackoffScalesWithSlowQueriesAndFailuresAndResetsOnRecovery() {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        AtomicLong simulatedQueryNanos = new AtomicLong(Duration.ofMillis(100).toNanos());
        AtomicBoolean fail = new AtomicBoolean(false);

        VardeAdmin admin = fakeAdmin(
            () -> {
                fakeNanos.addAndGet(simulatedQueryNanos.get());
                if (fail.get()) {
                    throw new VardeException("timeout");
                }
                return List.of(snapshot("orders", 1));
            },
            List::of,
            new AtomicReference<>()
        );
        Varde varde = fakeVarde(() -> true, admin);

        try (VardeQueueMetrics metrics = new VardeQueueMetrics(
            varde,
            Duration.ofSeconds(10),
            Duration.ofSeconds(5),
            4.0,
            Duration.ofSeconds(60),
            fakeNanos::get
        )) {
            // Fast query (100ms * 4 = 400ms < 10s) -> stays at base 10s
            metrics.refreshNow();
            assertThat(metrics.lastRefreshDuration()).isEqualTo(Duration.ofMillis(100));
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(10));

            // Slow query (6s * 4 = 24s) -> backs off to 24s
            simulatedQueryNanos.set(Duration.ofSeconds(6).toNanos());
            metrics.refreshNow();
            assertThat(metrics.lastRefreshDuration()).isEqualTo(Duration.ofSeconds(6));
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(24));

            // Very slow query (20s * 4 = 80s) -> clamped at maxRefreshInterval (60s)
            simulatedQueryNanos.set(Duration.ofSeconds(20).toNanos());
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(60));

            // Consecutive fast failures back off exponentially (10s -> 20s -> 40s -> 60s)
            simulatedQueryNanos.set(Duration.ofMillis(5).toNanos());
            fail.set(true);
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(10));
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(20));
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(40));
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(60));

            // Recovery resets back to base refresh interval
            fail.set(false);
            metrics.refreshNow();
            assertThat(metrics.nextRefreshDelay()).isEqualTo(Duration.ofSeconds(10));
        }
    }

    @Test
    void indexStatsRefreshesAtItsOwnCadenceAndCanBeDisabled() {
        AtomicLong fakeNanos = new AtomicLong(1_000_000_000L);
        AtomicInteger snapshotCalls = new AtomicInteger();
        AtomicInteger indexCalls = new AtomicInteger();

        VardeAdmin admin = fakeAdmin(
            () -> {
                snapshotCalls.incrementAndGet();
                return List.of(snapshot("orders", 2));
            },
            () -> {
                int c = indexCalls.incrementAndGet();
                return List.of(new VardeAdmin.IndexStats("run_queue_pkey", 4096L * c, 0.05, true));
            },
            new AtomicReference<>()
        );
        Varde varde = fakeVarde(() -> true, admin);

        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        try (VardeQueueMetrics metrics = new VardeQueueMetrics(
            varde,
            Duration.ofSeconds(10),
            Duration.ofMinutes(5),
            Duration.ofSeconds(5),
            4.0,
            Duration.ofMinutes(5),
            false,
            fakeNanos::get
        )) {
            metrics.bindTo(reg);
            assertThat(snapshotCalls.get()).isEqualTo(1);
            assertThat(indexCalls.get()).isEqualTo(1);
            assertThat(reg.get(VardeQueueMetrics.INDEX_SIZE_BYTES)
                .tag("index", "run_queue_pkey").gauge().value()).isEqualTo(4096.0);

            // 1 minute later: queueSnapshots runs again, but indexStats is skipped and cached value stays
            fakeNanos.addAndGet(Duration.ofMinutes(1).toNanos());
            metrics.refreshNow();
            assertThat(snapshotCalls.get()).isEqualTo(2);
            assertThat(indexCalls.get()).isEqualTo(1);
            assertThat(reg.get(VardeQueueMetrics.INDEX_SIZE_BYTES)
                .tag("index", "run_queue_pkey").gauge().value()).isEqualTo(4096.0);

            // After full 5 minutes: indexStats refreshes
            fakeNanos.addAndGet(Duration.ofMinutes(4).toNanos());
            metrics.refreshNow();
            assertThat(snapshotCalls.get()).isEqualTo(3);
            assertThat(indexCalls.get()).isEqualTo(2);
            assertThat(reg.get(VardeQueueMetrics.INDEX_SIZE_BYTES)
                .tag("index", "run_queue_pkey").gauge().value()).isEqualTo(8192.0);
        }

        // Duration.ZERO disables indexStats queries completely
        indexCalls.set(0);
        SimpleMeterRegistry disabledReg = new SimpleMeterRegistry();
        try (VardeQueueMetrics metrics = VardeQueueMetrics.builder(varde)
            .refreshInterval(Duration.ofSeconds(10))
            .indexRefreshInterval(Duration.ZERO)
            .build()) {
            metrics.bindTo(disabledReg);
            assertThat(indexCalls.get()).isZero();
            assertThat(disabledReg.find(VardeQueueMetrics.INDEX_SIZE_BYTES).gauge()).isNull();
        }
    }

    @Test
    void validatesBuilderArguments() {
        Varde varde = fakeVarde(() -> false, fakeAdmin(List::of, List::of, new AtomicReference<>()));
        assertThatThrownBy(() -> VardeQueueMetrics.builder(varde).refreshInterval(Duration.ZERO).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeQueueMetrics.builder(varde).indexRefreshInterval(Duration.ofSeconds(-1)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeQueueMetrics.builder(varde).queryTimeout(Duration.ofSeconds(-1)).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeQueueMetrics.builder(varde).backoffFactor(0.5).build())
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> VardeQueueMetrics.builder(varde)
            .refreshInterval(Duration.ofSeconds(30))
            .maxRefreshInterval(Duration.ofSeconds(10))
            .build())
            .isInstanceOf(IllegalArgumentException.class);
    }

    private static VardeAdmin.TopicQueueSnapshot snapshot(String topic, long ready) {
        Instant now = Instant.now();
        return VardeAdmin.TopicQueueSnapshot.builder(topic, now).ready(ready).oldestReadyAt(now).build();
    }

    private static VardeAdmin fakeAdmin(
        java.util.function.Supplier<List<VardeAdmin.TopicQueueSnapshot>> snapshots,
        java.util.function.Supplier<List<VardeAdmin.IndexStats>> indexes,
        AtomicReference<Duration> timeoutSink
    ) {
        ClusterAdmin cluster = (ClusterAdmin) Proxy.newProxyInstance(
            ClusterAdmin.class.getClassLoader(),
            new Class<?>[]{ClusterAdmin.class},
            (_, method, _) -> switch (method.getName()) {
                case "queueSnapshots" -> snapshots.get();
                case "indexStats" -> indexes.get();
                default -> throw new UnsupportedOperationException(method.getName());
            });
        final VardeAdmin[] holder = new VardeAdmin[1];
        holder[0] = (VardeAdmin) Proxy.newProxyInstance(
            VardeAdmin.class.getClassLoader(),
            new Class<?>[]{VardeAdmin.class},
            (_, method, args) -> switch (method.getName()) {
                case "withQueryTimeout" -> {
                    timeoutSink.set((Duration) args[0]);
                    yield holder[0];
                }
                case "cluster" -> cluster;
                default -> throw new UnsupportedOperationException(method.getName());
            });
        return holder[0];
    }

    private static Varde fakeVarde(java.util.function.BooleanSupplier running, VardeAdmin admin) {
        return (Varde) Proxy.newProxyInstance(
            Varde.class.getClassLoader(),
            new Class<?>[]{Varde.class},
            (_, method, _) -> switch (method.getName()) {
                case "isRunning" -> running.getAsBoolean();
                case "admin" -> admin;
                default -> null;
            });
    }
}
