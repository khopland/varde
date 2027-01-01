package io.github.khopland.varde.spring;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import io.github.khopland.varde.DeadLetterTask;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskSummary;
import io.github.khopland.varde.TopicInfo;
import io.github.khopland.varde.TopicQueueSnapshot;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.micrometer.VardeConcurrencyMetrics;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;
import io.github.khopland.varde.micrometer.VardeRateLimitMetrics;
import io.github.khopland.varde.ratelimit.RateLimit;
import io.github.khopland.varde.recurring.RecurringSchedule;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.VardeUiServer;
import org.springframework.context.SmartLifecycle;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.TypeReference;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for packaging metadata ({@code spring-configuration-metadata.json}),
 * {@code varde.enabled=false}, Multi-DataSource resolution across optional auto-configurations,
 * Native Image reflection hints, and {@code VardeMetricsAutoConfiguration}.
 */
class VardePackagingAndAutoConfigPolishTest {

    @Test
    void springConfigurationMetadataIsGeneratedAndDocumentsVardeProperties() throws Exception {
        try (InputStream in = getClass().getClassLoader()
                .getResourceAsStream("META-INF/spring-configuration-metadata.json")) {
            assertThat(in).as("META-INF/spring-configuration-metadata.json").isNotNull();
            String json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            JsonNode root = JsonMapper.builder().build().readTree(json);
            Set<String> propertyNames = root.path("properties").valueStream()
                .map(n -> n.path("name").asString())
                .collect(Collectors.toSet());
            assertThat(propertyNames).contains(
                "varde.enabled",
                "varde.schema",
                "varde.auto-start",
                "varde.topics"
            );
        }
    }

    @Test
    void vardeEnabledFalseSuppressesAllVardeAutoConfigurations() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeHeartbeatPoolAutoConfiguration.class,
                VardeObservabilityAutoConfiguration.class,
                VardeConcurrencyAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeMetricsAutoConfiguration.class,
                VardeRecurringAutoConfiguration.class,
                VardeUiAutoConfiguration.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(ObservationRegistry.class, ObservationRegistry::create)
            .withPropertyValues(
                "varde.enabled=false",
                "varde.ui.enabled=true",
                "varde.concurrency.enabled=true",
                "varde.pool-backpressure.enabled=true"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(VardeHeartbeatPool.class);
                assertThat(ctx).doesNotHaveBean(VardeScheduler.class);
                assertThat(ctx).doesNotHaveBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(MicrometerVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(ObservationVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(VardeQueueMetrics.class);
                assertThat(ctx).doesNotHaveBean(AdaptiveConcurrency.class);
                assertThat(ctx).doesNotHaveBean(PoolBackpressure.class);
                assertThat(ctx).doesNotHaveBean(VardeRateLimitMetrics.class);
                assertThat(ctx).doesNotHaveBean(VardeConcurrencyMetrics.class);
            });
    }

    @Test
    void lifecyclesStartBeforeWebServerAndStopAfterGracefulShutdown() {
        int webServerStartPhase = Integer.MAX_VALUE - 2048;
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeAutoConfiguration.class,
                VardeRecurringAutoConfiguration.class,
                VardeUiAutoConfiguration.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withPropertyValues(
                "varde.auto-start=false",
                "varde.ui.enabled=true",
                "varde.ui.standalone=true",
                "varde.ui.port=0"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                int enginePhase = ctx.getBean(VardeLifecycle.class).getPhase();
                int schedulerPhase = ctx.getBean("vardeSchedulerLifecycle", SmartLifecycle.class).getPhase();
                int uiPhase = ctx.getBean("vardeUiLifecycle", SmartLifecycle.class).getPhase();

                assertThat(enginePhase).isLessThan(schedulerPhase);
                assertThat(schedulerPhase).isLessThan(uiPhase);
                assertThat(uiPhase).isLessThan(webServerStartPhase);
            });
    }

    @Test
    void disablingQueueGaugesKeepsRateLimitAndConcurrencyMetricsBound() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeConcurrencyAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeMetricsAutoConfiguration.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(RateLimit.class, () -> RateLimit.builder(10, java.time.Duration.ofSeconds(1)).name("rl").build())
            .withPropertyValues(
                "varde.auto-start=false",
                "varde.metrics.queue-gauges-enabled=false",
                "varde.concurrency.enabled=true",
                "varde.pool-backpressure.enabled=true"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(VardeQueueMetrics.class);
                assertThat(ctx).hasSingleBean(VardeRateLimitMetrics.class);
                assertThat(ctx).hasSingleBean(VardeConcurrencyMetrics.class);
                MeterRegistry registry = ctx.getBean(MeterRegistry.class);
                assertThat(registry.find("varde.rate_limit.permits").tag("limiter", "rl").gauge()).isNotNull();
                assertThat(registry.find(VardeConcurrencyMetrics.CONCURRENCY_BACKPRESSURE).functionCounter()).isNotNull();
                assertThat(registry.find(VardeConcurrencyMetrics.POOL_SHEDDING).gauge()).isNotNull();
            });
    }

    @Test
    void producerOnlyModeSkipsSchedulerStartPruningAndHeartbeatSeries() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            // Seed a worker schedule beforehand to verify producer-only does not prune or fire it
            try (Varde worker = Varde.builder(db.dataSource()).migrateSchema(true).listenNotifications(false).producerOnly().build()) {
                worker.start();
                try (VardeScheduler seeded = new VardeScheduler(
                    db.dataSource(), worker, io.github.khopland.varde.PayloadCodecs.builtIn(), () -> java.time.Duration.ZERO)) {
                    seeded.register(RecurringSchedule.fixedRate("worker-nightly",
                        io.github.khopland.varde.TopicRef.keyOnly("reports"), "nightly", java.time.Duration.ofHours(1)));
                }
            }

            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    VardeObservabilityAutoConfiguration.class,
                    VardeAutoConfiguration.class,
                    VardeRecurringAutoConfiguration.class
                ))
                .withBean(DataSource.class, db::dataSource)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withPropertyValues(
                    "varde.migrate-schema=false",
                    "varde.mode=producer-only",
                    "varde.recurring.prune-unregistered=true"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    SmartLifecycle schedulerLifecycle = ctx.getBean("vardeSchedulerLifecycle", SmartLifecycle.class);
                    assertThat(schedulerLifecycle.isAutoStartup()).isFalse();
                    assertThat(schedulerLifecycle.isRunning()).isFalse();
                    // VardeScheduler bean remains usable for inspection/admin while leaving worker schedules intact
                    assertThat(ctx.getBean(VardeScheduler.class).find("worker-nightly")).isPresent();
                    // Producer-only node never registers varde.heartbeat.duration (avoids VardeNoHeartbeats false alert)
                    assertThat(ctx.getBean(MeterRegistry.class).find("varde.heartbeat.duration").timers()).isEmpty();
                });
        }
    }

    @Test
    void multiDataSourceResolvesVardeDataSourceInRecurringAndUi() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    VardeAutoConfiguration.class,
                    VardeRecurringAutoConfiguration.class,
                    VardeUiAutoConfiguration.class
                ))
                .withUserConfiguration(MultiDataSourceConfig.class)
                .withBean("vardeDb", DataSource.class, db::dataSource)
                .withPropertyValues(
                    "varde.data-source=vardeDb",
                    "varde.auto-start=false",
                    "varde.dedicated-heartbeat-pool=false",
                    "varde.ui.enabled=true",
                    "varde.ui.port=0",
                    "varde.ui.request-timeout=5s",
                    "varde.ui.max-concurrent-requests=2"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(Varde.class);
                    assertThat(ctx).hasSingleBean(VardeScheduler.class);
                    assertThat(ctx).hasSingleBean(VardeUiServer.class);
                });
        }
    }

    @Test
    void metricsAutoConfigurationsOrderAfterSimpleExportAndBackOffWithoutVardeMicrometer() {
        assertThat(VardeMetricsAutoConfiguration.class.getAnnotation(AutoConfiguration.class).afterName())
            .contains("org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration");

        // When Micrometer IS on the classpath but optional varde-micrometer is absent, starter loads cleanly
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeObservabilityAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeMetricsAutoConfiguration.class
            ))
            .withClassLoader(new FilteredClassLoader(
                MicrometerVardeObserver.class,
                ObservationVardeObserver.class,
                VardeQueueMetrics.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(ObservationRegistry.class, ObservationRegistry::create)
            .withPropertyValues("varde.auto-start=false")
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(MicrometerVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(ObservationVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(VardeQueueMetrics.class);
            });
    }

    @Test
    void runtimeHintsRegisterActuatorAndAdminDtos() {
        RuntimeHints hints = VardeRuntimeHintsTest.registerHints();

        assertThat(RuntimeHintsPredicates.reflection().onType(VardeHealth.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(Retention.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(Ordering.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(TopicInfo.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(TopicQueueSnapshot.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(TaskSummary.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(DeadLetterTask.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(
            TypeReference.of("io.github.khopland.varde.spring.VardeAdminRequests$DryRunResponse"))).accepts(hints);
    }

    @Test
    void micrometerObserverPreservesBatchSizeMdcInsideNestedTaskScope() {
        MicrometerVardeObserver observer = new MicrometerVardeObserver(new SimpleMeterRegistry());
        TestTask<String> t1 = TestTask.of("k1", "p1").withTopic("jobs").withId(101L);
        TestTask<String> t2 = TestTask.of("k2", "p2").withTopic("jobs").withId(102L);
        try (VardeObserver.Scope batchScope = observer.openBatchExecutionScope("jobs", List.of(t1, t2), List.of(Map.of(), Map.of()))) {
            assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
            try (VardeObserver.Scope taskScope = observer.openExecutionScope(t1, Map.of())) {
                assertThat(MDC.get(MicrometerVardeObserver.MDC_TASK_ID)).isEqualTo("101");
                assertThat(MDC.get(MicrometerVardeObserver.MDC_IDENTIFIER)).isEqualTo("k1");
                assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
            }
            assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isEqualTo("2");
            assertThat(MDC.get(MicrometerVardeObserver.MDC_TASK_ID)).isNull();
        }
        assertThat(MDC.get(MicrometerVardeObserver.MDC_BATCH_SIZE)).isNull();
    }

    @Configuration(proxyBeanMethods = false)
    static class MultiDataSourceConfig {
        @Bean
        @Primary
        DataSource appDataSource() {
            // Unreachable primary DataSource: if recurring/ui pick this instead of vardeDb, startup fails
            return new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/wrong");
        }
    }
}
