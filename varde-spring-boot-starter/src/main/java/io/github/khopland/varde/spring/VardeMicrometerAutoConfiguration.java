package io.github.khopland.varde.spring;

import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link MicrometerVardeObserver} when Micrometer and a {@link MeterRegistry} are present.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, MicrometerVardeObserver.class})
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(prefix = "varde", name = "enabled", havingValue = "true", matchIfMissing = true)
public class VardeMicrometerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MicrometerVardeObserver.class)
    public MicrometerVardeObserver vardeMicrometerObserver(MeterRegistry meterRegistry) {
        return new MicrometerVardeObserver(meterRegistry);
    }
}
