package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeFeedMetrics} when Micrometer and {@code varde-feed} are available.
 */
@AutoConfiguration(
    after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class},
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, VardeFeeds.class, VardeFeedMetrics.class})
@ConditionalOnBean({VardeFeeds.class, MeterRegistry.class})
@ConditionalOnProperty(prefix = "varde.metrics", name = "queue-gauges-enabled", havingValue = "true", matchIfMissing = true)
public class VardeFeedMetricsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeFeedMetrics.class)
    public VardeFeedMetrics vardeFeedMetrics(VardeFeeds feeds, MeterRegistry meterRegistry, VardeProperties properties) {
        VardeFeedMetrics metrics = new VardeFeedMetrics(feeds, properties.getMetrics().getQueueRefreshInterval());
        metrics.bindTo(meterRegistry);
        return metrics;
    }
}
