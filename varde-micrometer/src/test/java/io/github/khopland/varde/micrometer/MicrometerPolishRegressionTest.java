package io.github.khopland.varde.micrometer;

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
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.feed.FeedContext;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.feed.source.CursorCodec;
import io.github.khopland.varde.feed.source.CursorSource;
import io.github.khopland.varde.feed.source.FeedSource;
import io.github.khopland.varde.feed.source.Page;
import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.WorkflowTester;
import io.github.khopland.varde.workflow.RunHandle;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowHandler;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.junit.VardeExtension;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;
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
                    yield List.of(new VardeAdmin.TopicQueueSnapshot(
                        "orders", 3, 1, 2, 0, 0, Instant.now(), null, Instant.now(), 0));
                }
                case "indexStats" -> List.of(
                    new VardeAdmin.IndexStats("run_queue_pkey", 1024L, 0.05, true),
                    new VardeAdmin.IndexStats("run_queue_pkey_ccnew", 2048L, 0.01, false),
                    new VardeAdmin.IndexStats("run_queue_pkey_ccnew1", 2048L, 0.01, false),
                    new VardeAdmin.IndexStats("run_queue_pkey_ccold", 512L, 0.2, false)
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
    void feedAndFlowMetricsSupportMultipleRegistriesAndSurviveDbErrors() {
        VardeExtension ext = VardeExtension.create();
        VardeWorkflows flows = VardeWorkflows.builder()
            .handlers(new SampleWorkflow())
            .build();
        VardeFeeds feeds = VardeFeeds.builder()
            .handler(new SampleFeedHandler())
            .build();
        ext.configure(b -> b.configure(flows).configure(feeds));
        ext.beforeEach(null);
        try {
            SimpleMeterRegistry reg1 = new SimpleMeterRegistry();
            SimpleMeterRegistry reg2 = new SimpleMeterRegistry();

            VardeFeedMetrics feedMetrics = new VardeFeedMetrics(feeds, Duration.ofSeconds(30));
            feedMetrics.bindTo(reg1);
            feedMetrics.bindTo(reg2);

            VardeWorkflowMetrics flowMetrics = new VardeWorkflowMetrics(flows, Duration.ofSeconds(30));
            flowMetrics.bindTo(reg1);
            flowMetrics.bindTo(reg2);

            RunHandle<Void> run = flows.start(SampleWorkflow.class, "wf-1", "hello");
            WorkflowTester.of(flows, ext.tester()).runToEnd(run);
            feedMetrics.refreshNow();
            flowMetrics.refreshNow();

            assertThat(reg1.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
            assertThat(reg2.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
            assertThat(reg1.get("varde.workflow.workflows").gauge().value()).isEqualTo(1.0);
            assertThat(reg2.get("varde.workflow.workflows").gauge().value()).isEqualTo(1.0);
            assertThat(reg1.find("varde.workflow.runs").tag("workflow", "sample-wf").gauges()).isNotEmpty();
            assertThat(reg2.find("varde.workflow.runs").tag("workflow", "sample-wf").gauges()).isNotEmpty();

            // Even after closing the underlying pool, scraping metrics must never throw and break /actuator/prometheus
            ext.varde().close();
            feeds.close();
            assertThat(reg1.get("varde.workflow.runs.attention").gauge().value()).isGreaterThanOrEqualTo(0.0);
            assertThat(reg2.get("varde.feed.count").gauge().value()).isEqualTo(1.0);
        } finally {
            ext.afterEach(null);
        }
    }

    @Test
    void micrometerObserverClassifiesCancelled() {
        SimpleMeterRegistry reg = new SimpleMeterRegistry();
        MicrometerVardeObserver observer = new MicrometerVardeObserver(reg);
        Instant now = Instant.now();
        TaskEvent.Run run = new TaskEvent.Run("jobs", 7L, "k1", 1, 0, now, now, null, null, Map.of(), Map.of());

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

        @VardeName("obs.child")
        final class ChildHandler implements TopicHandler<String> {
            @Override
            public Decision handle(Task<String> task) {
                return Decision.success();
            }
        }

        AtomicInteger attempts = new AtomicInteger();
        @VardeName("obs.parent")
        final class ParentHandler implements TopicHandler<String> {
            @Override
            public Decision handle(Task<String> task) {
                task.push(ChildHandler.class, "child-" + attempts.incrementAndGet(), "v");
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
            ext.varde().push(TaskDraft.of(ParentHandler.class, "p1", "go"));
            ext.tester().drain(ParentHandler.class);
            // Advance clock so the retry scheduled on attempt 1 is promoted and runs attempt 2
            ext.advanceClock(Duration.ofSeconds(1));
            ext.tester().drain(ParentHandler.class);
            ext.tester().drain(ChildHandler.class);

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

    @VardeName("sample-wf")
    static final class SampleWorkflow implements WorkflowHandler<String, Void> {
        @Override
        public @Nullable Void run(String input, Flow flow) {
            return null;
        }
    }

    @VardeName("sample-feed")
    static final class SampleFeedHandler implements FeedHandler<String> {
        @Override
        public FeedSource source() {
            return new CursorSource<String, Long>() {
                @Override
                public CursorCodec<Long> cursors() {
                    return CursorCodec.number();
                }

                @Override
                public Long beginning(String partition) {
                    return 0L;
                }

                @Override
                public Page<String, Long> read(String partition, Long cursor, int max) {
                    return Page.empty(cursor);
                }
            };
        }

        @Override
        public void onEntry(String entry, FeedContext ctx) {}
    }
}
