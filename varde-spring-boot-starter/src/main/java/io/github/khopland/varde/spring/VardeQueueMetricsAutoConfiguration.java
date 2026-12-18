package io.github.khopland.varde.spring;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.micrometer.VardeQueueMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeQueueMetrics} when Micrometer and {@link Varde} are available.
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
@ConditionalOnBean({Varde.class, MeterRegistry.class})
@ConditionalOnProperty(prefix = "varde.metrics", name = "queue-gauges-enabled", havingValue = "true", matchIfMissing = true)
public class VardeQueueMetricsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeQueueMetrics.class)
    public VardeQueueMetrics vardeQueueMetrics(Varde varde, MeterRegistry meterRegistry, VardeProperties properties) {
        VardeProperties.Metrics m = properties.getMetrics();
        VardeQueueMetrics.Builder builder = VardeQueueMetrics.builder(varde)
            .refreshInterval(m.getQueueRefreshInterval())
            .queryTimeout(m.getQueueQueryTimeout())
            .backoffFactor(m.getQueueBackoffFactor());
        if (m.getQueueMaxRefreshInterval() != null) {
            builder.maxRefreshInterval(m.getQueueMaxRefreshInterval());
        }
        VardeQueueMetrics metrics = builder.build();
        metrics.bindTo(meterRegistry);
        return metrics;
    }
}
