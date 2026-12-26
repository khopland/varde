package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;
import io.github.khopland.varde.micrometer.VardeWorkflowMetrics;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;
import io.github.khopland.varde.micrometer.VardeResilienceMetrics;
import io.github.khopland.varde.resilience.AdaptiveConcurrency;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.DeadLetterGuard;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;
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
 * Registers the gauges of {@code varde-micrometer} ({@code varde.metrics.*}): queue depths for the engine, and feed and
 * workflow gauges when {@code varde-feed} and {@code varde-workflow} are in use. They refresh in the background.
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(
    after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class, VardeWorkflowAutoConfiguration.class},
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, VardeQueueMetrics.class})
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(prefix = "varde.metrics", name = "queue-gauges-enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeMetricsProperties.class)
public class VardeMetricsAutoConfiguration {

    static class Queues {
        @Bean
        @ConditionalOnBean(Varde.class)
        @ConditionalOnMissingBean(VardeQueueMetrics.class)
        VardeQueueMetrics vardeQueueMetrics(Varde varde, MeterRegistry meterRegistry, VardeMetricsProperties properties) {
            VardeQueueMetrics.Builder builder = VardeQueueMetrics.builder(varde)
                .refreshInterval(properties.getQueueRefreshInterval())
                .queryTimeout(properties.getQueueQueryTimeout())
                .backoffFactor(properties.getQueueBackoffFactor());
            if (properties.getQueueMaxRefreshInterval() != null) {
                builder.maxRefreshInterval(properties.getQueueMaxRefreshInterval());
            }
            VardeQueueMetrics metrics = builder.build();
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }

    @ConditionalOnClass({VardeFeeds.class, VardeFeedMetrics.class})
    static class Feeds {
        @Bean
        @ConditionalOnBean(VardeFeeds.class)
        @ConditionalOnMissingBean(VardeFeedMetrics.class)
        VardeFeedMetrics vardeFeedMetrics(VardeFeeds feeds, MeterRegistry meterRegistry, VardeMetricsProperties properties) {
            VardeFeedMetrics.Builder builder = VardeFeedMetrics.builder(feeds)
                .refreshInterval(properties.getQueueRefreshInterval())
                .queryTimeout(properties.getQueueQueryTimeout())
                .backoffFactor(properties.getQueueBackoffFactor());
            if (properties.getQueueMaxRefreshInterval() != null) {
                builder.maxRefreshInterval(properties.getQueueMaxRefreshInterval());
            }
            VardeFeedMetrics metrics = builder.build();
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }

    @ConditionalOnClass({VardeWorkflows.class, VardeWorkflowMetrics.class})
    static class Flows {
        @Bean
        @ConditionalOnBean(VardeWorkflows.class)
        @ConditionalOnMissingBean(VardeWorkflowMetrics.class)
        VardeWorkflowMetrics vardeWorkflowMetrics(VardeWorkflows flows, MeterRegistry meterRegistry, VardeMetricsProperties properties) {
            VardeWorkflowMetrics.Builder builder = VardeWorkflowMetrics.builder(flows)
                .refreshInterval(properties.getQueueRefreshInterval())
                .queryTimeout(properties.getQueueQueryTimeout())
                .backoffFactor(properties.getQueueBackoffFactor());
            if (properties.getQueueMaxRefreshInterval() != null) {
                builder.maxRefreshInterval(properties.getQueueMaxRefreshInterval());
            }
            VardeWorkflowMetrics metrics = builder.build();
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }

    @ConditionalOnClass({CircuitBreaker.class, VardeResilienceMetrics.class})
    static class Resilience {
        @Bean
        @ConditionalOnMissingBean(VardeResilienceMetrics.class)
        VardeResilienceMetrics vardeResilienceMetrics(
            ObjectProvider<CircuitBreaker> circuitBreakers,
            ObjectProvider<RateLimit> rateLimits,
            ObjectProvider<PrioritizingTaskLimiter> limiters,
            ObjectProvider<DeadLetterGuard> guards,
            ObjectProvider<AdaptiveConcurrency> adaptive,
            MeterRegistry meterRegistry
        ) {
            VardeResilienceMetrics metrics = new VardeResilienceMetrics(
                circuitBreakers.orderedStream().toList(),
                rateLimits.orderedStream().toList(),
                limiters.orderedStream().toList(),
                guards.orderedStream().toList(),
                adaptive.orderedStream().toList()
            );
            metrics.bindTo(meterRegistry);
            return metrics;
        }
    }
}
