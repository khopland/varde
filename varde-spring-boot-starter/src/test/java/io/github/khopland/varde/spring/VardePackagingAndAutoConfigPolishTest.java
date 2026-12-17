package io.github.khopland.varde.spring;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.sql.DataSource;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeName;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.crypto.KeyWrapper;
import io.github.khopland.varde.crypto.PostgresKeyStore;
import io.github.khopland.varde.crypto.VardeCrypto;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.flow.Flow;
import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.flow.VoidWorkflowHandler;
import io.github.khopland.varde.flow.WorkflowOptions;
import io.github.khopland.varde.junit.EmbeddedVardePostgres;
import io.github.khopland.varde.junit.TestTask;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;
import io.github.khopland.varde.micrometer.VardeFlowMetrics;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;
import io.github.khopland.varde.recurring.VardeScheduler;
import io.github.khopland.varde.ui.VardeUiServer;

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
 * workflow YAML retry overrides, Native Image reflection hints, and {@code VardeFlowMetricsAutoConfiguration}.
 */
class VardePackagingAndAutoConfigPolishTest {

    private static final String TEST_KEY_32B = Base64.getEncoder().encodeToString(new byte[32]);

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
                "varde.topics",
                "varde.flow.workflows",
                "varde.feed.feeds",
                "varde.crypto.keks"
            );
        }
    }

    @Test
    void vardeEnabledFalseSuppressesAllVardeAutoConfigurations() {
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeHeartbeatPoolAutoConfiguration.class,
                VardeMicrometerAutoConfiguration.class,
                VardeObservationAutoConfiguration.class,
                VardeFeedAutoConfiguration.class,
                VardeFlowAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeQueueMetricsAutoConfiguration.class,
                VardeFeedMetricsAutoConfiguration.class,
                VardeFlowMetricsAutoConfiguration.class,
                VardeRecurringAutoConfiguration.class,
                VardeUiAutoConfiguration.class,
                VardeCryptoAutoConfiguration.class
            ))
            .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
            .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
            .withBean(ObservationRegistry.class, ObservationRegistry::create)
            .withPropertyValues(
                "varde.enabled=false",
                "varde.ui.enabled=true",
                "varde.crypto.keks.k1=" + TEST_KEY_32B,
                "varde.crypto.subject-hash-key=" + TEST_KEY_32B
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).doesNotHaveBean(Varde.class);
                assertThat(ctx).doesNotHaveBean(VardeHeartbeatPool.class);
                assertThat(ctx).doesNotHaveBean(VardeFeeds.class);
                assertThat(ctx).doesNotHaveBean(VardeFlows.class);
                assertThat(ctx).doesNotHaveBean(VardeCrypto.class);
                assertThat(ctx).doesNotHaveBean(KeyWrapper.class);
                assertThat(ctx).doesNotHaveBean(PostgresKeyStore.class);
                assertThat(ctx).doesNotHaveBean(VardeScheduler.class);
                assertThat(ctx).doesNotHaveBean(VardeUiServer.class);
                assertThat(ctx).doesNotHaveBean(MicrometerVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(ObservationVardeObserver.class);
                assertThat(ctx).doesNotHaveBean(VardeQueueMetrics.class);
                assertThat(ctx).doesNotHaveBean(VardeFeedMetrics.class);
                assertThat(ctx).doesNotHaveBean(VardeFlowMetrics.class);
            });
    }

    @Test
    void multiDataSourceResolvesVardeDataSourceInRecurringUiAndCrypto() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    VardeAutoConfiguration.class,
                    VardeRecurringAutoConfiguration.class,
                    VardeUiAutoConfiguration.class,
                    VardeCryptoAutoConfiguration.class
                ))
                .withUserConfiguration(MultiDataSourceConfig.class)
                .withBean("vardeDb", DataSource.class, db::dataSource)
                .withPropertyValues(
                    "varde.data-source=vardeDb",
                    "varde.auto-start=false",
                    "varde.dedicated-heartbeat-pool=false",
                    "varde.ui.enabled=true",
                    "varde.ui.port=0",
                    "varde.crypto.keks.k1=" + TEST_KEY_32B,
                    "varde.crypto.subject-hash-key=" + TEST_KEY_32B
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(Varde.class);
                    assertThat(ctx).hasSingleBean(VardeScheduler.class);
                    assertThat(ctx).hasSingleBean(VardeUiServer.class);
                    assertThat(ctx).hasSingleBean(PostgresKeyStore.class);
                    assertThat(ctx).hasSingleBean(VardeCrypto.class);
                });
        }
    }

    @Test
    void workflowYamlRetryOverridesPreserveHandlerRetryPolicy() {
        try (EmbeddedVardePostgres.TestDatabase db = EmbeddedVardePostgres.createDatabase()) {
            new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(
                    VardeFlowAutoConfiguration.class,
                    VardeAutoConfiguration.class,
                    VardeFlowMetricsAutoConfiguration.class
                ))
                .withBean(DataSource.class, db::dataSource)
                .withBean(MeterRegistry.class, SimpleMeterRegistry::new)
                .withBean(CustomRetryWorkflow.class, CustomRetryWorkflow::new)
                .withPropertyValues(
                    "varde.dedicated-heartbeat-pool=false",
                    "varde.flow.workflows.custom-retry-wf.retry.initial-delay=3s",
                    "varde.flow.workflows.custom-retry-wf.retry.multiplier=4.0"
                )
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    VardeFlows flows = ctx.getBean(VardeFlows.class);
                    assertThat(ctx).hasSingleBean(VardeFlowMetrics.class);

                    // Inspect the registered WorkflowOptions via reflection or behavior:
                    // Handler configured attempts(9) + deadLetterAt(IllegalStateException.class);
                    // YAML overrode initialDelay=3s and multiplier=4.0 -> both must be preserved!
                    var defMethod = VardeFlows.class.getDeclaredMethod("requireDefinitionByName", String.class);
                    defMethod.setAccessible(true);
                    Object def = defMethod.invoke(flows, "custom-retry-wf");
                    var optionsMethod = def.getClass().getDeclaredMethod("options");
                    optionsMethod.setAccessible(true);
                    WorkflowOptions opts = (WorkflowOptions) optionsMethod.invoke(def);
                    RetryPolicy policy = opts.retryPolicy();
                    assertThat(policy.initialDelay()).isEqualTo(Duration.ofSeconds(3));
                    assertThat(policy.multiplier()).isEqualTo(4.0);
                    assertThat(policy.maxAttempts()).isEqualTo(9);
                    assertThat(policy.classify(new IllegalStateException("fatal")))
                        .isEqualTo(RetryPolicy.FailureKind.DEAD_LETTER);
                });
        }
    }

    @Test
    void metricsAutoConfigurationsOrderAfterSimpleExportAndBackOffWithoutVardeMicrometer() {
        assertThat(VardeQueueMetricsAutoConfiguration.class.getAnnotation(AutoConfiguration.class).afterName())
            .contains("org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration");
        assertThat(VardeFeedMetricsAutoConfiguration.class.getAnnotation(AutoConfiguration.class).afterName())
            .contains("org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration");
        assertThat(VardeFlowMetricsAutoConfiguration.class.getAnnotation(AutoConfiguration.class).afterName())
            .contains("org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration");

        // When Micrometer IS on the classpath but optional varde-micrometer is absent, starter loads cleanly
        new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                VardeMicrometerAutoConfiguration.class,
                VardeObservationAutoConfiguration.class,
                VardeAutoConfiguration.class,
                VardeQueueMetricsAutoConfiguration.class,
                VardeFeedMetricsAutoConfiguration.class,
                VardeFlowMetricsAutoConfiguration.class
            ))
            .withClassLoader(new FilteredClassLoader(
                MicrometerVardeObserver.class,
                ObservationVardeObserver.class,
                VardeQueueMetrics.class,
                VardeFeedMetrics.class,
                VardeFlowMetrics.class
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
                assertThat(ctx).doesNotHaveBean(VardeFeedMetrics.class);
                assertThat(ctx).doesNotHaveBean(VardeFlowMetrics.class);
            });
    }

    @Test
    void runtimeHintsRegisterActuatorAndAdminDtos() {
        RuntimeHints hints = new RuntimeHints();
        new VardeRuntimeHints().registerHints(hints, getClass().getClassLoader());

        assertThat(RuntimeHintsPredicates.reflection().onType(VardeHealth.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(Retention.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(Ordering.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(VardeAdmin.TopicInfo.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(VardeAdmin.TopicQueueSnapshot.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(VardeAdmin.TaskSummary.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(VardeAdmin.DeadLetterTask.class)).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(
            TypeReference.of("io.github.khopland.varde.feed.PeekPage"))).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(
            TypeReference.of("io.github.khopland.varde.feed.FeedStatus"))).accepts(hints);
        assertThat(RuntimeHintsPredicates.reflection().onType(
            TypeReference.of("io.github.khopland.varde.spring.VardeAdminController$DryRunResponse"))).accepts(hints);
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
            // Unreachable primary DataSource: if recurring/ui/crypto pick this instead of vardeDb, startup fails
            return new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/wrong");
        }
    }

    @VardeName("custom-retry-wf")
    static final class CustomRetryWorkflow implements VoidWorkflowHandler<String> {
        @Override
        public void configure(WorkflowOptions.Builder options) {
            options.retryPolicy(RetryPolicy.standard()
                .attempts(9)
                .deadLetterAt(IllegalStateException.class));
        }

        @Override
        public void execute(Flow flow, String input) {}
    }
}
