package io.github.khopland.varde.spring;

import java.time.Duration;
import javax.sql.DataSource;

import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.micrometer.VardeConcurrencyMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import static org.assertj.core.api.Assertions.assertThat;

class VardeConcurrencyAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(
            VardeConcurrencyAutoConfiguration.class,
            VardeAutoConfiguration.class,
            VardeMetricsAutoConfiguration.class
        ))
        .withPropertyValues("varde.auto-start=false")
        .withBean(DataSource.class, () -> new DriverManagerDataSource("jdbc:postgresql://127.0.0.1:1/unused"))
        .withBean(MeterRegistry.class, SimpleMeterRegistry::new);

    @Test
    void disabledByDefault() {
        runner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx).hasSingleBean(Varde.class);
            assertThat(ctx).doesNotHaveBean(AdaptiveConcurrency.class);
            assertThat(ctx).doesNotHaveBean(PoolBackpressure.class);
        });
    }

    @Test
    void createsAdaptiveConcurrencyAndPoolBackpressureAndBindsMetricsWhenEnabled() {
        runner
            .withPropertyValues(
                "varde.pool-backpressure.enabled=true",
                "varde.pool-backpressure.name=pb-web",
                "varde.pool-backpressure.max-utilization=0.80",
                "varde.pool-backpressure.resume-utilization=0.60",
                "varde.pool-backpressure.exclude-topics[0]=urgent",
                "varde.pool-backpressure.floor-concurrency=1",
                "varde.pool-backpressure.max-wait=150ms",
                "varde.concurrency.enabled=true",
                "varde.concurrency.name=ac-webhooks",
                "varde.concurrency.topics[0]=webhooks",
                "varde.concurrency.min-concurrency=2",
                "varde.concurrency.initial-concurrency=4",
                "varde.concurrency.max-concurrency=12",
                "varde.concurrency.global-max-concurrency=24",
                "varde.concurrency.backoff-ratio=0.6"
            )
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                assertThat(ctx).hasSingleBean(PoolBackpressure.class);
                assertThat(ctx).hasSingleBean(AdaptiveConcurrency.class);
                assertThat(ctx).hasSingleBean(VardeConcurrencyMetrics.class);

                PoolBackpressure poolGuard = ctx.getBean(PoolBackpressure.class);
                assertThat(poolGuard.name()).isEqualTo("pb-web");
                assertThat(poolGuard.policy().maxUtilization()).isEqualTo(0.80);
                assertThat(poolGuard.policy().resumeUtilization()).isEqualTo(0.60);
                assertThat(poolGuard.policy().floorConcurrency()).isEqualTo(1);
                assertThat(poolGuard.policy().maxWait()).isEqualTo(Duration.ofMillis(150));
                assertThat(poolGuard.appliesTo("reports", TopicOptions.defaults())).isTrue();
                assertThat(poolGuard.appliesTo("urgent", TopicOptions.defaults())).isFalse();

                AdaptiveConcurrency adaptive = ctx.getBean(AdaptiveConcurrency.class);
                assertThat(adaptive.name()).isEqualTo("ac-webhooks");
                assertThat(adaptive.appliesTo("webhooks", TopicOptions.defaults())).isTrue();
                assertThat(adaptive.appliesTo("other", TopicOptions.defaults())).isFalse();

                MeterRegistry registry = ctx.getBean(MeterRegistry.class);
                assertThat(registry.find(VardeConcurrencyMetrics.CONCURRENCY_BACKPRESSURE)
                    .tag("limiter", "ac-webhooks").functionCounter()).isNotNull();
                assertThat(registry.find(VardeConcurrencyMetrics.POOL_SHEDDING)
                    .tag("limiter", "pb-web").gauge()).isNotNull();
                assertThat(registry.find(VardeConcurrencyMetrics.POOL_SHED_TRANSITIONS)
                    .tag("limiter", "pb-web").functionCounter()).isNotNull();
            });
    }

    @Test
    void rejectsBothIncludeAndExcludeTopicsOnPoolBackpressure() {
        runner
            .withPropertyValues(
                "varde.pool-backpressure.enabled=true",
                "varde.pool-backpressure.include-topics[0]=a",
                "varde.pool-backpressure.exclude-topics[0]=b"
            )
            .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void bindsMetricsForUserDeclaredBeansEvenWhenPropertiesAreDisabled() {
        runner
            .withBean(AdaptiveConcurrency.class, () -> AdaptiveConcurrency.builder().name("custom-ac").build())
            .withBean(PoolBackpressure.class, () -> PoolBackpressure.builder().name("custom-pb").build())
            .run(ctx -> {
                assertThat(ctx).hasNotFailed();
                MeterRegistry registry = ctx.getBean(MeterRegistry.class);
                assertThat(registry.find(VardeConcurrencyMetrics.CONCURRENCY_BACKPRESSURE)
                    .tag("limiter", "custom-ac").functionCounter()).isNotNull();
                assertThat(registry.find(VardeConcurrencyMetrics.POOL_DEFERRED)
                    .tag("limiter", "custom-pb").functionCounter()).isNotNull();
            });
    }
}
