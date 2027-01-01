package io.github.khopland.varde.micrometer;


import io.github.khopland.varde.IndexStats;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.TopicRef;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.ClusterAdmin;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.junit.VardeExtension;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for Micrometer metrics (strong refs, DB outage backoff, _ccnew filtering,
 * multi-registry binding, cancelled outcome, batch MDC preservation, and Observation push spans).
 */
class MicrometerPolishRegressionTest {

    @Test
    void queueMetricsBacksOffOnDbOutageAndSkipsTransientReindexNames() {
        AtomicInteger snapshotCalls = new AtomicInteger();
        AtomicReference<RuntimeException> failWith = new AtomicReference<>();

        ClusterAdmin fakeCluster = (ClusterAdmin) Proxy.newProxyInstance(
            ClusterAdmin.class.getClassLoader(),
            new Class<?>[]{ClusterAdmin.class},
            (_, method, _) -> switch (method.getName()) {
                case "queueSnapshots" -> {
                    snapshotCalls.incrementAndGet();
                    RuntimeException err = failWith.get();
                    if (err != null) {
                        throw err;
                    }
                    yield List.of(TopicQueueSnapshot.builder("orders", Instant.now())
                        .ready(3)
                        .active(1)
                        .scheduled(2)
                        .oldestReadyAt(Instant.now())
                        .build());
                }
                case "indexStats" -> List.of(
                    new IndexStats("run_queue_pkey", 1024L, 0.05, true),
                    new IndexStats("run_queue_pkey_ccnew", 2048L, 0.01, false),
                    new IndexStats("run_queue_pkey_ccnew1", 2048L, 0.01, false),
                    new IndexStats("run_queue_pkey_ccold", 512L, 0.2, false)
                );
                default -> throw new UnsupportedOperationException(method.getName());
            });
        VardeAdmin fakeAdmin = (VardeAdmin) Proxy.newProxyInstance(
            VardeAdmin.class.getClassLoader(),
            new Class<?>[]{VardeAdmin.class},
            (_, method, _) -> switch (method.getName()) {
                case "cluster" -> fakeCluster;
                default -> throw new UnsupportedOperationException(method.getName());
            });

        Varde fakeVarde = (Varde) Proxy.newProxyInstance(
            Varde.class.getClassLoader(),
            new Class<?>[]{Varde.class},
            (_, method, _) -> switch (method.getName()) {
                case "isRunning" -> true;
                case "admin" -> fakeAdmin;
                default -> null;
            });

        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        VardeQueueMetrics metrics = new VardeQueueMetrics(fakeVarde, Duration.ofSeconds(30));
        metrics.bindTo(reg);

        // Only real index registered; transient _ccnew / _ccnew1 / _ccold skipped
        assertThat(reg.find(VardeQueueMetrics.INDEX_SIZE_BYTES).gauges())
            .extracting(g -> g.getId().getTag("index"))
            .containsExactly("run_queue_pkey");
        assertThat(snapshotCalls.get()).isEqualTo(1);

        // Simulate DB outage and force refresh: multiple gauge reads during scrape only hit DB once
        failWith.set(new VardeException("DB down"));
        metrics.refreshNow();
        assertThat(snapshotCalls.get()).isEqualTo(2);

        for (Gauge g : reg.find(VardeQueueMetrics.TASKS).gauges()) {
            assertThat(g.value()).isGreaterThanOrEqualTo(0.0);
        }
        assertThat(reg.get(VardeQueueMetrics.TOPICS).gauge().value()).isEqualTo(1.0);
        // Backed off: did NOT re-query DB on every gauge read during the outage
        assertThat(snapshotCalls.get()).isEqualTo(2);
    }

    @Test
    void queueMetricsSupportMultipleRegistriesAndSurviveDbErrors() {
        VardeExtension ext = VardeExtension.create();
        ext.beforeEach(null);
        try {
            SimpleMeterRegistry reg1 = new SimpleMeterRegistry();
            SimpleMeterRegistry reg2 = new SimpleMeterRegistry();
            VardeQueueMetrics metrics = new VardeQueueMetrics(ext.varde(), Duration.ofSeconds(30));
            metrics.bindTo(reg1);
            metrics.bindTo(reg2);
            metrics.refreshNow();

            // Even after closing the underlying pool, scraping metrics must never throw and break /actuator/prometheus
            ext.varde().close();
            metrics.refreshNow();
            assertThat(reg1.get(VardeQueueMetrics.TOPICS).gauge().value()).isGreaterThanOrEqualTo(0.0);
            assertThat(reg2.get(VardeQueueMetrics.TOPICS).gauge().value()).isGreaterThanOrEqualTo(0.0);
        } finally {
            ext.afterEach(null);
        }
    }

    @Test
    void micrometerObserverClassifiesCancelled() {
        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(reg);
        Instant now = Instant.now();
        TaskEvent.Run run = TaskEvent.Run.builder("jobs", 7L, "k1", now, now).build();

        observer.onEvent(new TaskEvent.Cancelled(run, Duration.ofMillis(3), Duration.ofMillis(1)));

        assertThat(reg.get("varde.tasks.handled").tag("topic", "jobs").tag("outcome", "cancelled").counter().count())
            .isEqualTo(1.0);
        assertThat(reg.find("varde.tasks.handled").tag("topic", "jobs").tag("outcome", "succeeded").counter())
            .isNull();
    }

    @Test
    void observationPushSpanWrapsSqlAndMarksErrorOnRollback() {
        ObservationRegistry obsRegistry = ObservationRegistry.create();
        List<Observation.Context> startedPushes = new CopyOnWriteArrayList<>();
        List<Observation.Context> stoppedPushes = new CopyOnWriteArrayList<>();
        List<String> receivedTraceparents = new CopyOnWriteArrayList<>();

        obsRegistry.observationConfig().observationHandler(new ObservationHandler<>() {
            @Override
            public boolean supportsContext(Observation.Context context) {
                return context instanceof ObservationVardeObserver.PushContext
                    || context instanceof ObservationVardeObserver.ReceiveContext;
            }

            @Override
            public void onStart(Observation.Context context) {
                if (context instanceof ObservationVardeObserver.PushContext push) {
                    startedPushes.add(push);
                    Map<String, String> carrier = push.getCarrier();
                    if (carrier != null) {
                        carrier.put("traceparent", "00-11111111111111111111111111111111-2222222222222222-01");
                    }
                } else if (context instanceof ObservationVardeObserver.ReceiveContext recv) {
                    String tp = recv.getGetter().get(recv.getCarrier(), "traceparent");
                    if (tp != null) {
                        receivedTraceparents.add(tp);
                    }
                }
            }

            @Override
            public void onStop(Observation.Context context) {
                if (context instanceof ObservationVardeObserver.PushContext push) {
                    stoppedPushes.add(push);
                }
            }
        });

        final TopicRef<String> CHILD_HANDLER_TOPIC = TopicRef.of("obs.child", String.class);
        final class ChildHandler implements TopicHandler<String> {
            @Override public TopicRef<String> topic() { return CHILD_HANDLER_TOPIC; }
            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        AtomicInteger attempts = new AtomicInteger();
        final TopicRef<String> PARENT_HANDLER_TOPIC = TopicRef.of("obs.parent", String.class);
        final class ParentHandler implements TopicHandler<String> {
            @Override public TopicRef<String> topic() { return PARENT_HANDLER_TOPIC; }
            @Override
            public Decision handle(Task<String> task) {
                task.push(CHILD_HANDLER_TOPIC, "child-" + attempts.incrementAndGet(), "v");
                if (attempts.get() == 1) {
                    // First attempt fails -> staged push must be marked errored, NOT a happy completed span
                    return Decision.retryAfter(Duration.ZERO, new IllegalStateException("retry once"));
                }
                return Decision.success();
            }
        }

        VardeExtension ext = VardeExtension.create().configure(b -> b
            .observer(new ObservationVardeObserver(obsRegistry))
            .handler(new ParentHandler())
            .handler(new ChildHandler()));
        ext.beforeEach(null);
        try {
            // Direct push starts and stops once SQL completes with no error
            ext.varde().push(TaskDraft.of(PARENT_HANDLER_TOPIC, "p1", "go"));
            ext.tester().drain(PARENT_HANDLER_TOPIC);
            // Advance clock so the retry scheduled on attempt 1 is promoted and runs attempt 2
            ext.advanceClock(Duration.ofSeconds(1));
            ext.tester().drain(PARENT_HANDLER_TOPIC);
            ext.tester().drain(CHILD_HANDLER_TOPIC);

            // 1 direct push + 2 staged pushes (attempt 1 rolled back, attempt 2 committed) = 3 push observations
            assertThat(startedPushes).hasSize(3);
            assertThat(stoppedPushes).hasSize(3);

            // Direct push (index 0): succeeded with no error
            assertThat(stoppedPushes.get(0).getError()).isNull();
            // First staged push (attempt 1, returned Decision.retry): marked errored!
            assertThat(stoppedPushes.get(1).getError()).isNotNull();
            // Second staged push (attempt 2, committed): succeeded with no error
            assertThat(stoppedPushes.get(2).getError()).isNull();

            // Traceparent propagated to both parent and committed child task
            assertThat(receivedTraceparents)
                .hasSizeGreaterThanOrEqualTo(2)
                .allMatch("00-11111111111111111111111111111111-2222222222222222-01"::equals);
        } finally {
            ext.afterEach(null);
        }
    }
}
