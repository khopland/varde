package io.github.khopland.varde.spring;

import io.github.khopland.varde.flow.VardeFlows;
import io.github.khopland.varde.micrometer.VardeFlowMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeFlowMetrics} when Micrometer and {@code varde-flow} are available.
 */
@AutoConfiguration(
    after = {VardeAutoConfiguration.class, VardeFlowAutoConfiguration.class},
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, VardeFlows.class, VardeFlowMetrics.class})
@ConditionalOnBean({VardeFlows.class, MeterRegistry.class})
@ConditionalOnProperty(prefix = "varde.metrics", name = "queue-gauges-enabled", havingValue = "true", matchIfMissing = true)
public class VardeFlowMetricsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeFlowMetrics.class)
    public VardeFlowMetrics vardeFlowMetrics(VardeFlows flows, MeterRegistry meterRegistry, VardeProperties properties) {
        VardeFlowMetrics metrics = new VardeFlowMetrics(flows, properties.getMetrics().getQueueRefreshInterval());
        metrics.bindTo(meterRegistry);
        return metrics;
    }
}
