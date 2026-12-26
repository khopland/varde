package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.PayloadUpcasters;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.MDC;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeReference;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests PR 2 production Spring Boot features:
 * - topic processing routing (include/exclude globs, fail-fast on unmatched, push-only mode)
 * - per-topic YAML overrides (preserving Java RetryPolicy exception classifiers, fail-fast on unknown topic)
 * - varde.mdc-headers propagation through system_meta across hops without polluting user headers
 * - ObservationVardeObserver W3C trace propagation through system_meta
 * - Micrometer queue-wait timer & cached VardeQueueMetrics gauges
 * - GraalVM AOT VardeRuntimeHints
 */
class VardeProductionConfigAndObservabilityTest {

    /** Delegates to a per-test body so each test can register the same topics with its own behaviour. */
    private abstract static class ScriptedHandler implements TopicHandler<String> {
        private final TaskHandler<String> body;

        ScriptedHandler(TaskHandler<String> body) {
            this.body = body;
        }

        @Override
        public void configure(TopicOptions.Builder options) {
            options.pollInterval(Duration.ofMillis(20));
        }

        @Override
        public Decision handle(Task<String> task) throws Exception {
            return body.handle(task);
        }
    }

    @VardeName("reports.fast")
    private static final class ReportsFast extends ScriptedHandler {
        ReportsFast(TaskHandler<String> body) {
            super(body);
        }
    }

    @VardeName("reports.heavy")
    private static final class ReportsHeavy extends ScriptedHandler {
        ReportsHeavy(TaskHandler<String> body) {
            super(body);
        }
    }

    @VardeName("orders.sync")
    private static final class OrdersSync extends ScriptedHandler {
        OrdersSync(TaskHandler<String> body) {
            super(body);
        }
    }

    /** Configures the {@code reports.fast} topic in code so YAML overrides have something to layer over. */
    @VardeName("reports.fast")
    private static final class TunedReportsFast implements TopicHandler<String> {
        @Override
        public void configure(TopicOptions.Builder options) {
            options
                .concurrency(2)
                .batchSize(5)
                .retryPolicy(RetryPolicy.standard().attempts(3).deadLetterAt(IllegalArgumentException.class));
        }

        @Override
        public Decision handle(Task<String> task) {
            return Decision.success();
        }
    }

    /** Producer-only topic: pushed from here, handled by some other service. */
    @VardeName("orders.sync")
    private interface OrdersSyncTopic extends TopicSpec<String> {}

    private ApplicationContextRunner baseRunner(EmbeddedVardePostgres.TestDatabase db) {
        return new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeObservabilityAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeMetricsAutoConfiguration.class
            ))
            .withBean(DataSource.class, db::dataSource)
            .withPropertyValues(
                "varde.migrate-schema=false",
                "varde.heartbeat-interval=100ms",
                "varde.node-lease=1s"
            );
    }

    @Test
    void processingIncludeExcludeGlobsRouteWorkersAndFailFastOnUnmatchedPattern() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            List<String> processed = new CopyOnWriteArrayList<>();
            CountDownLatch fastDone = new CountDownLatch(1);

            ApplicationContextRunner runner = baseRunner(db)
                .withBean(ReportsFast.class, () -> new ReportsFast(task -> {
                    processed.add("fast:" + task.payload());
                    fastDone.countDown();
                    return Decision.success();
                }))
                .withBean(ReportsHeavy.class, () -> new ReportsHeavy(task -> {
                    processed.add("heavy:" + task.payload());
                    return Decision.success();
                }))
                .withBean(OrdersSync.class, () -> new OrdersSync(task -> {
                    processed.add("orders:" + task.payload());
                    return Decision.success();
                }));

            runner
                .withPropertyValues(
                    "varde.worker.include-topics[0]=reports.*",
                    "varde.worker.exclude-topics[0]=reports.heavy"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeEngine engine = (VardeEngine) ctx.getBean(Varde.class);
                    assertThat(engine.processingTopicNames()).containsExactly("reports.fast");
                    assertThat(engine.admin().cluster().nodes()).singleElement()
                        .satisfies(node -> assertThat(node.topics()).containsExactly("reports.fast"));

                    engine.push(TaskDraft.of(ReportsFast.class, "f1", "ok"));
                    engine.push(TaskDraft.of(ReportsHeavy.class, "h1", "wait"));
                    engine.push(TaskDraft.of(OrdersSync.class, "o1", "wait"));

                    assertThat(fastDone.await(5, TimeUnit.SECONDS)).isTrue();

                    // This node has no workers for the others, so they wait for a node that runs them
                    assertThat(processed).containsExactly("fast:ok");
                    assertThat(engine.admin().topic(ReportsHeavy.class).stats().ready()).isEqualTo(1);
                    assertThat(engine.admin().topic(OrdersSync.class).stats().ready()).isEqualTo(1);
                });

            // Unmatched pattern fails startup fast
            runner
                .withPropertyValues("varde.worker.include-topics[0]=nonexistent.*")
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure()).hasRootCauseInstanceOf(VardeSetupException.class);
                });
        }
    }

    @Test
    void theOlderNamesOfTheWorkerTopicsStillWork() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            baseRunner(db)
                .withBean(ReportsFast.class, () -> new ReportsFast(_ -> Decision.success()))
                .withBean(OrdersSync.class, () -> new OrdersSync(_ -> Decision.success()))
                .withPropertyValues("varde.processing.include[0]=orders.*", "varde.worker.exclude-topics[0]=reports.*")
                .run(ctx -> assertThat(((VardeEngine) ctx.getBean(Varde.class)).processingTopicNames()).containsExactly("orders.sync"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"varde.mode=producer-only", "varde.processing.enabled=false"})
    void producerOnlyModeRegistersTopicsAndAllowsPushingWithoutClaiming(String property) {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            List<String> processed = new CopyOnWriteArrayList<>();
            ApplicationContextRunner runner = baseRunner(db)
                .withBean(ReportsFast.class, () -> new ReportsFast(task -> {
                    processed.add(task.identifier());
                    return Decision.success();
                }));
            runner
                .withPropertyValues(property)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeEngine engine = (VardeEngine) ctx.getBean(Varde.class);
                    assertThat(engine.isRunning()).isTrue();
                    assertThat(engine.isHealthy()).isTrue();
                    assertThat(engine.health().producerOnly()).isTrue();
                    assertThat(new VardeHealthIndicator(engine).health().getDetails()).containsEntry("producerOnly", true);
                    assertThat(engine.processingTopicNames()).isEmpty();
                    assertThat(engine.usesDirectListenConnection()).isFalse();
                    assertThat(engine.admin().cluster().nodes()).as("no row in varde.node").isEmpty();

                    engine.push(TaskDraft.of(ReportsFast.class, "p1", "payload"));
                    assertThat(processed).isEmpty();
                    assertThat(engine.admin().topic(ReportsFast.class).stats().ready()).isEqualTo(1);
                });

            // A producer-only node runs no topics, so it can't be told which
            runner
                .withPropertyValues(property, "varde.worker.include-topics[0]=reports.*")
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure()).hasRootCauseInstanceOf(VardeSetupException.class)
                        .rootCause().hasMessageContaining("producer-only");
                });
        }
    }

    @Test
    void perTopicYamlOverridesUpdateOptionsPreserveExceptionClassifiersAndFailFastOnUnknownTopic() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            baseRunner(db)
                .withBean(TunedReportsFast.class, TunedReportsFast::new)
                .withPropertyValues(
                    "varde.topics.[reports.fast].concurrency=12",
                    "varde.topics.[reports.fast].batch-size=25",
                    "varde.topics.[reports.fast].ordering=SINGULAR",
                    "varde.topics.[reports.fast].lane-blocking=ON_DEAD_LETTER_AND_SUSPENDED",
                    "varde.topics.[reports.fast].batch-deadline=5m",
                    "varde.topics.[reports.fast].listening-poll-interval=250ms",
                    "varde.topics.[reports.fast].retention.succeeded=14d",
                    "varde.topics.[reports.fast].retention.dead-letters=90d",
                    "varde.topics.[reports.fast].retry.max-attempts=8",
                    "varde.topics.[reports.fast].retry.initial-delay=2s",
                    "varde.topics.[reports.fast].retry.max-delay=2m"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeEngine engine = (VardeEngine) ctx.getBean(Varde.class);
                    TopicOptions opts = engine.registeredTopicOptions("reports.fast");
                    assertThat(opts).isNotNull();
                    assertThat(opts.concurrency()).isEqualTo(12);
                    assertThat(opts.batchSize()).isEqualTo(25);
                    assertThat(opts.ordering()).isEqualTo(Ordering.SINGULAR);
                    assertThat(opts.laneBlocking()).isEqualTo(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);
                    assertThat(opts.batchDeadline()).isEqualTo(Duration.ofMinutes(5));
                    assertThat(opts.listeningPollInterval()).isEqualTo(Duration.ofMillis(250));
                    assertThat(opts.retention().succeeded()).isEqualTo(Duration.ofDays(14));
                    assertThat(opts.retention().filtered()).isEqualTo(Duration.ofDays(7));
                    assertThat(opts.retention().deadLetters()).isEqualTo(Duration.ofDays(90));
                    assertThat(opts.retryPolicy().maxAttempts()).isEqualTo(8);
                    assertThat(opts.retryPolicy().initialDelay()).isEqualTo(Duration.ofSeconds(2));
                    assertThat(opts.retryPolicy().maxDelay()).isEqualTo(Duration.ofMinutes(2));
                    // Java-configured exception classification rule MUST be preserved across YAML overrides!
                    assertThat(opts.retryPolicy().classify(new IllegalArgumentException("bad")))
                        .isEqualTo(RetryPolicy.FailureKind.DEAD_LETTER);
                });

            // Typo / unknown topic fails startup fast
            baseRunner(db)
                .withBean(TunedReportsFast.class, TunedReportsFast::new)
                .withPropertyValues(
                    "varde.topics.typo-topic.concurrency=8"
                )
                .run(ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure()).hasRootCauseInstanceOf(VardeSetupException.class);
                });
        }
    }

    @Test
    void perTopicYamlOverridesSetFairOrderingAndItsPerKeyLimit() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            baseRunner(db)
                .withBean(TunedReportsFast.class, TunedReportsFast::new)
                .withPropertyValues(
                    "varde.topics.[reports.fast].ordering=FAIR",
                    "varde.topics.[reports.fast].max-concurrency-per-key=3"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeEngine engine = (VardeEngine) ctx.getBean(Varde.class);
                    TopicOptions opts = engine.registeredTopicOptions("reports.fast");
                    assertThat(opts.ordering()).isEqualTo(Ordering.FAIR);
                    assertThat(opts.maxConcurrencyPerKey()).isEqualTo(3);
                });

            // The limit needs FAIR ordering
            baseRunner(db)
                .withBean(TunedReportsFast.class, TunedReportsFast::new)
                .withPropertyValues("varde.topics.[reports.fast].max-concurrency-per-key=3")
                .run(ctx -> assertThat(ctx).hasFailed());
        }
    }

    @Test
    void propagatedHeadersReachTheNextTaskAndTheMdcAlsoOnOtherThreads() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            Map<String, String> seen = new java.util.concurrent.ConcurrentHashMap<>();
            CountDownLatch done = new CountDownLatch(1);
            ReportsFast hop1 = new ReportsFast(task -> {
                Thread.ofVirtual().start(TopicScope.capture().wrap(() -> {
                    seen.put("thread", String.valueOf(MDC.get("tenantId")));
                    task.push(ReportsHeavy.class, task.identifier(), "hop2");
                })).join();
                return Decision.success();
            });
            ReportsHeavy hop2 = new ReportsHeavy(task -> {
                seen.putAll(task.headers());
                seen.put("mdc", MDC.get("tenantId") + "/" + MDC.get("orderRef") + "/" + MDC.get("plain"));
                done.countDown();
                return Decision.success();
            });
            baseRunner(db)
                .withBean(ReportsFast.class, () -> hop1)
                .withBean(ReportsHeavy.class, () -> hop2)
                .withPropertyValues(
                    "varde.headers.propagate=tenant-id,order-ref,plain",
                    "varde.headers.mdc.order-ref=orderRef")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    ctx.getBean(Varde.class).push(TaskDraft.builder(ReportsFast.class, "r").payload("hop1")
                        .header(HeaderKey.TENANT_ID, "acme").header("order-ref", "o-7").header("plain", "p").header("own", "x").build());
                    assertThat(done.await(20, TimeUnit.SECONDS)).isTrue();
                    assertThat(seen).isEqualTo(Map.of("thread", "acme", "tenant-id", "acme", "order-ref", "o-7", "plain", "p",
                        "mdc", "acme/o-7/null"));
                });

            baseRunner(db).withPropertyValues("varde.headers.mdc.order-ref=orderRef").run(ctx -> {
                assertThat(ctx).hasFailed();
                assertThat(ctx.getStartupFailure()).rootCause().hasMessageContaining("varde.headers.propagate");
            });
        }
    }

    @Test
    void anUpcasterBeanReadsPayloadsOfTheRelease() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            java.util.concurrent.CompletableFuture<String> read = new java.util.concurrent.CompletableFuture<>();
            baseRunner(db)
                .withBean(ReportsFast.class, () -> new ReportsFast(task -> {
                    read.complete(String.valueOf(task.payload()));
                    return Decision.success();
                }))
                .withBean(PayloadUpcasters.class, () -> PayloadUpcasters.builder()
                    .topic(ReportsFast.class, start -> start.from(1, String.class, old -> "v2:" + old)).build())
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    ctx.getBean(Varde.class).admin().topic(ReportsFast.class).pushRaw(new VardeAdmin.ManualTask("r", "json",
                        "\"old\"".getBytes(java.nio.charset.StandardCharsets.UTF_8), Map.of(), Insertion.APPEND, null, false, null));
                    assertThat(read.get(20, TimeUnit.SECONDS)).isEqualTo("v2:old");
                });
        }
    }

    @Test
    void mdcHeadersObservationTracingWaitTimerAndQueueGaugesWorkEndToEnd() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            ObservationRegistry obsRegistry = ObservationRegistry.create();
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
                        var carrier = push.getCarrier();
                        if (carrier != null) {
                            carrier.put("traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01");
                        }
                    } else if (context instanceof ObservationVardeObserver.ReceiveContext recv) {
                        String tp = recv.getGetter().get(recv.getCarrier(), "traceparent");
                        if (tp != null) {
                            receivedTraceparents.add(tp);
                        }
                    }
                }
            });

            AtomicReference<String> hop1Correlation = new AtomicReference<>();
            AtomicReference<String> hop1MdcTopic = new AtomicReference<>();
            AtomicReference<Map<String, String>> hop1Headers = new AtomicReference<>();
            AtomicReference<String> hop2Correlation = new AtomicReference<>();
            CountDownLatch hop2Done = new CountDownLatch(1);

            ReportsFast hop1 = new ReportsFast(task -> {
                hop1Correlation.set(MDC.get("correlationId"));
                hop1MdcTopic.set(MDC.get(MicrometerVardeObserver.MDC_TOPIC));
                hop1Headers.set(task.headers());
                // Downstream staged push should automatically carry MDC + trace context
                task.push(ReportsHeavy.class, task.identifier(), "hop2");
                return Decision.success();
            });
            ReportsHeavy hop2 = new ReportsHeavy(_ -> {
                hop2Correlation.set(MDC.get("correlationId"));
                hop2Done.countDown();
                return Decision.success();
            });

            baseRunner(db)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(ObservationRegistry.class, () -> obsRegistry)
                .withBean(ReportsFast.class, () -> hop1)
                .withBean(ReportsHeavy.class, () -> hop2)
                .withBean(VardeConfigurer.class, () -> b -> b.producerTopic(OrdersSyncTopic.class, _ -> {}))
                .withPropertyValues(
                    "varde.mdc-headers[0]=correlationId",
                    "varde.metrics.queue-refresh-interval=50ms"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    MeterRegistry meters = ctx.getBean(MeterRegistry.class);
                    VardeQueueMetrics queueMetrics = ctx.getBean(VardeQueueMetrics.class);

                    // Push one ready task to producer-only topic so queue gauges see a live ready backlog
                    varde.push(TaskDraft.of(OrdersSyncTopic.class, "backlog-1", "waiting"));

                    MDC.put("correlationId", "corr-xyz-99");
                    try {
                        varde.push(TaskDraft.builder(ReportsFast.class, "req-1")
                            .payload("hop1")
                            .header("user-key", "user-val")
                            .build());
                    } finally {
                        MDC.remove("correlationId");
                    }

                    assertThat(hop2Done.await(5, TimeUnit.SECONDS)).isTrue();

                    // MDC propagated across both hops while user headers stayed untouched
                    assertThat(hop1Correlation.get()).isEqualTo("corr-xyz-99");
                    assertThat(hop1MdcTopic.get()).isEqualTo("reports.fast");
                    assertThat(hop1Headers.get()).containsExactlyEntriesOf(Map.of("user-key", "user-val"));
                    assertThat(hop2Correlation.get()).isEqualTo("corr-xyz-99");

                    // W3C traceparent propagated through system_meta via ObservationVardeObserver
                    assertThat(receivedTraceparents)
                        .hasSizeGreaterThanOrEqualTo(2)
                        .allMatch("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"::equals);

                    // Queue wait timer recorded
                    assertThat(meters.get("varde.queue.wait")
                        .tag("topic", "reports.fast")
                        .tag("attempt", "first")
                        .timer().count()).isEqualTo(1L);

                    // Cached queue gauges reflect backlog on orders.sync
                    queueMetrics.refreshNow();
                    assertThat(meters.get(VardeQueueMetrics.TOPICS).gauge().value()).isGreaterThanOrEqualTo(3.0);
                    assertThat(meters.get(VardeQueueMetrics.TASKS)
                        .tag("topic", "orders.sync")
                        .tag("state", "ready")
                        .gauge().value()).isEqualTo(1.0);
                    assertThat(meters.get(VardeQueueMetrics.OLDEST_READY_SECONDS)
                        .tag("topic", "orders.sync")
                        .gauge().value()).isGreaterThanOrEqualTo(0.0);
                });
        }
    }

    @Test
    void runtimeHintsRegisterSqlUiAndHikariReflection() {
        RuntimeHints hints = new RuntimeHints();
        new VardeRuntimeHints().registerHints(hints, getClass().getClassLoader());

        assertThat(RuntimeHintsPredicates.resource()
            .forResource("io/github/khopland/varde/db/V001__varde_schema.sql")).accepts(hints);
        assertThat(RuntimeHintsPredicates.resource()
            .forResource("io/github/khopland/varde/ui/static/index.html")).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection()
            .onType(TypeReference.of("com.zaxxer.hikari.HikariDataSource"))).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection()
            .onType(VardeHealth.TopicIssue.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection()
            .onType(TopicHealthPolicy.class)).accepts(hints);
    }

    @Test
    void healthPolicyPropertiesAndIndicatorSurfaceTopicSlaIssues() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            CountDownLatch allProcessed = new CountDownLatch(4);
            ReportsFast flaky = new ReportsFast(task -> {
                allProcessed.countDown();
                return "fail".equals(task.payload())
                    ? Decision.deadLetter(new IllegalStateException("downstream down"))
                    : Decision.success();
            });
            ReportsHeavy exempt = new ReportsHeavy(_ -> Decision.success());

            baseRunner(db)
                .withConfiguration(AutoConfigurations.of(VardeHealthAutoConfiguration.class))
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(ReportsFast.class, () -> flaky)
                .withBean(ReportsHeavy.class, () -> exempt)
                .withPropertyValues(
                    "varde.metrics.queue-refresh-interval=100ms",
                    "varde.metrics.queue-query-timeout=3s",
                    "varde.metrics.queue-backoff-factor=2.5",
                    "varde.metrics.queue-max-refresh-interval=2m",
                    "varde.defaults.health.max-failure-rate=0.2",
                    "varde.defaults.health.failure-window=10m",
                    "varde.defaults.health.min-samples=4",
                    "varde.topics.[reports.fast].retry.max-attempts=1",
                    "varde.topics.[reports.heavy].health.enabled=false"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    VardeEngine engine = (VardeEngine) varde;
                    VardeHealthIndicator indicator = ctx.getBean(VardeHealthIndicator.class);

                    TopicOptions fastOpts = engine.registeredTopicOptions("reports.fast");
                    TopicOptions heavyOpts = engine.registeredTopicOptions("reports.heavy");
                    assertThat(fastOpts).isNotNull();
                    assertThat(fastOpts.healthPolicy()).isNotNull();
                    assertThat(fastOpts.healthPolicy().maxFailureRate()).isEqualTo(0.2);
                    assertThat(heavyOpts).isNotNull();
                    assertThat(heavyOpts.healthPolicy()).isNull();

                    varde.push(TaskDraft.of(ReportsFast.class, "ok-1", "ok"));
                    varde.push(TaskDraft.of(ReportsFast.class, "ok-2", "ok"));
                    varde.push(TaskDraft.of(ReportsFast.class, "bad-1", "fail"));
                    varde.push(TaskDraft.of(ReportsFast.class, "bad-2", "fail"));
                    assertThat(allProcessed.await(10, TimeUnit.SECONDS)).isTrue();

                    // Wait until decision commits have finished so health observes all 4 outcomes
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    org.springframework.boot.health.contributor.Health health = indicator.health();
                    while (System.nanoTime() < deadline && !Boolean.TRUE.equals(health.getDetails().get("degraded"))) {
                        Thread.sleep(10);
                        health = indicator.health();
                    }

                    assertThat(health.getDetails().get("degraded")).isEqualTo(true);
                    @SuppressWarnings("unchecked")
                    List<VardeHealth.TopicIssue> issues =
                        (List<VardeHealth.TopicIssue>) health.getDetails().get("topicIssues");
                    assertThat(issues)
                        .hasSize(1)
                        .first()
                        .satisfies(issue -> {
                            assertThat(issue.topic()).isEqualTo("reports.fast");
                            assertThat(issue.kind()).isEqualTo(VardeHealth.IssueKind.FAILURE_RATE);
                        });
                });
        }
    }

    @Test
    void queueSizeHealthPropertiesSurfacePerTopicAndTotalIssues() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            baseRunner(db)
                .withConfiguration(AutoConfigurations.of(VardeHealthAutoConfiguration.class))
                .withBean(ReportsFast.class, () -> new ReportsFast(_ -> Decision.success()))
                .withBean(ReportsHeavy.class, () -> new ReportsHeavy(_ -> Decision.success()))
                .withPropertyValues(
                    "varde.processing.enabled=false",
                    "varde.health.max-total-queue-size=2",
                    "varde.defaults.health.max-queue-size=1",
                    "varde.topics.[reports.heavy].health.max-queue-size=5"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    VardeEngine engine = (VardeEngine) varde;
                    VardeHealthIndicator indicator = ctx.getBean(VardeHealthIndicator.class);

                    assertThat(engine.registeredTopicOptions("reports.fast").healthPolicy().maxQueueSize())
                        .isEqualTo(1L);
                    assertThat(engine.registeredTopicOptions("reports.heavy").healthPolicy().maxQueueSize())
                        .isEqualTo(5L);

                    varde.push(TaskDraft.of(ReportsFast.class, "f1", "a"));
                    varde.push(TaskDraft.of(ReportsFast.class, "f2", "b"));
                    varde.push(TaskDraft.of(ReportsHeavy.class, "h1", "c"));

                    org.springframework.boot.health.contributor.Health health = indicator.health();
                    assertThat(health.getStatus()).isEqualTo(org.springframework.boot.health.contributor.Status.UP);
                    assertThat(health.getDetails().get("degraded")).isEqualTo(true);
                    @SuppressWarnings("unchecked")
                    List<VardeHealth.TopicIssue> issues =
                        (List<VardeHealth.TopicIssue>) health.getDetails().get("topicIssues");
                    assertThat(issues)
                        .extracting(VardeHealth.TopicIssue::topic, VardeHealth.TopicIssue::kind)
                        .containsExactlyInAnyOrder(
                            org.assertj.core.groups.Tuple.tuple("reports.fast", VardeHealth.IssueKind.QUEUE_SIZE),
                            org.assertj.core.groups.Tuple.tuple(VardeHealth.TopicIssue.ALL_TOPICS, VardeHealth.IssueKind.TOTAL_QUEUE_SIZE)
                        );
                });
        }
    }

    @Test
    void retentionPurgeCallbackBeanIsAutoWiredAndInvokedTransactionally() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            CountDownLatch processed = new CountDownLatch(1);
            List<io.github.khopland.varde.RetentionPurgeCallback.PurgeBatch> batches = new CopyOnWriteArrayList<>();
            io.github.khopland.varde.RetentionPurgeCallback callback = (conn, batch) -> {
                assertThat(conn.getAutoCommit()).isFalse();
                batches.add(batch);
            };
            baseRunner(db)
                .withBean(ReportsFast.class, () -> new ReportsFast(_ -> {
                    processed.countDown();
                    return Decision.success();
                }))
                .withBean(io.github.khopland.varde.RetentionPurgeCallback.class, () -> callback)
                .withPropertyValues("varde.topics.[reports.fast].retention.succeeded=1d")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    Varde varde = ctx.getBean(Varde.class);
                    long taskId = varde.push(TaskDraft.of(ReportsFast.class, "p1", "ok")).taskId();
                    assertThat(processed.await(10, TimeUnit.SECONDS)).isTrue();

                    // Wait for outcome row to commit, then backdate completed_at so purge deletes it
                    long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
                    int updated = 0;
                    while (System.nanoTime() < deadline && updated == 0) {
                        try (var conn = db.dataSource().getConnection();
                             var ps = conn.prepareStatement(
                                 "UPDATE varde.task_outcome SET completed_at = now() - interval '2 days' WHERE task_id = ?")) {
                            ps.setLong(1, taskId);
                            updated = ps.executeUpdate();
                        }
                        if (updated == 0) {
                            Thread.sleep(10);
                        }
                    }
                    assertThat(updated).isEqualTo(1);

                    while (System.nanoTime() < deadline && batches.isEmpty()) {
                        ((VardeEngine) varde).purgeOnce(); // unless the node's own housekeeping is at it already
                    }
                    assertThat(batches)
                        .hasSize(1)
                        .first()
                        .satisfies(batch -> {
                            assertThat(batch.topic()).isEqualTo("reports.fast");
                            assertThat(batch.target()).isEqualTo(io.github.khopland.varde.RetentionPurgeCallback.Target.OUTCOME);
                            assertThat(batch.taskIds()).containsExactly(taskId);
                        });
                });
        }
    }
}
