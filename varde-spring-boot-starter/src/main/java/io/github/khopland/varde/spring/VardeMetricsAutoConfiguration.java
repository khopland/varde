package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.micrometer.VardeConcurrencyMetrics;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;
import io.github.khopland.varde.micrometer.VardeRateLimitMetrics;
import io.github.khopland.varde.ratelimit.RateLimit;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the gauges of {@code varde-micrometer} ({@code varde.metrics.*}): queue depths for the engine.
 * They refresh in the background.
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(
    after = VardeAutoConfiguration.class,
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, VardeQueueMetrics.class})
@ConditionalOnBean(MeterRegistry.class)
@EnableConfigurationProperties(VardeMetricsProperties.class)
public class VardeMetricsAutoConfiguration {

    @ConditionalOnProperty(prefix = "varde.metrics", name = "queue-gauges-enabled", havingValue = "true", matchIfMissing = true)
    static class Queues {
        @Bean
        @ConditionalOnBean(Varde.class)
        @ConditionalOnMissingBean(VardeQueueMetrics.class)
        VardeQueueMetrics vardeQueueMetrics(Varde varde, MeterRegistry meterRegistry, VardeMetricsProperties properties) {
            VardeQueueMetrics.Builder builder = VardeQueueMetrics.builder(varde)
                .refreshInterval(properties.getQueueRefreshInterval())
                .indexRefreshInterval(properties.getIndexRefreshInterval())
                .queryTimeout(properties.getQueueQueryTimeout())
                .backoffFactor(properties.getQueueBackoffFactor())
                .leaderOnly(properties.isQueueGaugesLeaderOnly());
            if (properties.getQueueMaxRefreshInterval() != null) {
                builder.maxRefreshInterval(properties.getQueueMaxRefreshInterval());
            }
            VardeQueueMetrics metrics = builder.build();
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }

    @ConditionalOnClass({RateLimit.class, VardeRateLimitMetrics.class})
    static class RateLimits {
        @Bean
        @ConditionalOnBean(Varde.class)
        @ConditionalOnMissingBean(VardeRateLimitMetrics.class)
        VardeRateLimitMetrics vardeRateLimitMetrics(
            ObjectProvider<RateLimit> rateLimits,
            MeterRegistry meterRegistry
        ) {
            VardeRateLimitMetrics metrics = new VardeRateLimitMetrics(rateLimits.orderedStream().toList());
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }

    @ConditionalOnClass({AdaptiveConcurrency.class, PoolBackpressure.class, VardeConcurrencyMetrics.class})
    static class Concurrency {
        @Bean
        @ConditionalOnBean(Varde.class)
        @ConditionalOnMissingBean(VardeConcurrencyMetrics.class)
        VardeConcurrencyMetrics vardeConcurrencyMetrics(
            ObjectProvider<AdaptiveConcurrency> adaptiveLimiters,
            ObjectProvider<PoolBackpressure> poolGuards,
            MeterRegistry meterRegistry
        ) {
            VardeConcurrencyMetrics metrics = new VardeConcurrencyMetrics(
                adaptiveLimiters.orderedStream().toList(),
                poolGuards.orderedStream().toList()
            );
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }
}
