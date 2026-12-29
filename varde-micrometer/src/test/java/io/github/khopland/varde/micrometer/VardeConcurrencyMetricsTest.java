package io.github.khopland.varde.micrometer;

import java.net.ConnectException;
import java.time.Duration;
import java.util.List;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.extension.PoolUsage;
import io.github.khopland.varde.junit.ExtensionHarness;
import io.github.khopland.varde.junit.TestTask;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class VardeConcurrencyMetricsTest {

    private static final TopicRef<String> WEBHOOKS = TopicRef.of("webhooks", String.class);

    @Test
    void bindsPerTopicAdaptiveConcurrencyGaugesAndPoolBackpressureMeters() {
        AdaptiveConcurrency adaptive = AdaptiveConcurrency.builder()
            .name("ac-webhooks")
            .topics(WEBHOOKS)
            .initialConcurrency(4)
            .maxConcurrency(10)
            .backoffRatio(0.5)
            .build();
        PoolBackpressure poolGuard = PoolBackpressure.builder()
            .name("pb-main")
            .topics(WEBHOOKS)
            .maxUtilization(0.75)
            .build();

        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        new VardeConcurrencyMetrics(List.of(adaptive), List.of(poolGuard)).bindTo(registry);

        try (ExtensionHarness h = ExtensionHarness.of(poolGuard, adaptive)
                .topic("webhooks", TopicOptions.builder().concurrency(10).build())
                .poolUsage(PoolUsage.of(20, 20, 8, 0, Duration.ZERO))
                .start()) {
            assertThat(h.claim("webhooks", 10, 4).claimed()).isEqualTo(4);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_LIMIT)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(4.0);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_IN_FLIGHT)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(4.0);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_STATE)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(0.0);

            // Trigger a deferred claim + a backpressure retry
            assertThat(h.claim("webhooks", 10, 4).deferred()).isTrue();
            h.run("webhooks", TestTask.of(WEBHOOKS, "k-1", "p"), _ -> Decision.retry(new ConnectException("429")));
            h.finishBatch("webhooks", 4);

            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_LIMIT)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(2.0);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_IN_FLIGHT)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(0.0);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_STATE)
                .tag("limiter", "ac-webhooks").tag("topic", "webhooks").gauge().value()).isEqualTo(1.0); // COOLDOWN
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_DEFERRED)
                .tag("limiter", "ac-webhooks").functionCounter().count()).isEqualTo(1.0);
            assertThat(registry.get(VardeConcurrencyMetrics.CONCURRENCY_BACKPRESSURE)
                .tag("limiter", "ac-webhooks").functionCounter().count()).isEqualTo(1.0);

            // Trigger pool shedding at 80%
            h.poolUsage(PoolUsage.of(20, 20, 16, 0, Duration.ZERO));
            assertThat(h.claim("webhooks", 4, 4).deferred()).isTrue();

            assertThat(registry.get(VardeConcurrencyMetrics.POOL_SHEDDING)
                .tag("limiter", "pb-main").gauge().value()).isEqualTo(1.0);
            assertThat(registry.get(VardeConcurrencyMetrics.POOL_UTILIZATION)
                .tag("limiter", "pb-main").gauge().value()).isEqualTo(0.8);
            assertThat(registry.get(VardeConcurrencyMetrics.POOL_SHED_TRANSITIONS)
                .tag("limiter", "pb-main").functionCounter().count()).isEqualTo(1.0);
            assertThat(registry.get(VardeConcurrencyMetrics.POOL_DEFERRED)
                .tag("limiter", "pb-main").functionCounter().count()).isEqualTo(1.0);
            assertThat(registry.get(VardeConcurrencyMetrics.POOL_THROTTLED)
                .tag("limiter", "pb-main").functionCounter().count()).isEqualTo(0.0);
        }
    }
}
