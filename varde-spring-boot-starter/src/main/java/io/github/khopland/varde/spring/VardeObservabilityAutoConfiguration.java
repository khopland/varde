package io.github.khopland.varde.spring;

import io.github.khopland.varde.micrometer.MicrometerSchedulerObserver;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.recurring.SchedulerObserver;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the {@code varde-micrometer} observers, so Varde reports to Micrometer metrics and
 * observations. Each needs its registry bean. They are registered before Varde is built, which picks them up.
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(
    before = {
        VardeAutoConfiguration.class,
        VardeRecurringAutoConfiguration.class
    },
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration",
        "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration"
    }
)
@ConditionalOnProperty(prefix = "varde", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeObservabilityAutoConfiguration {

    /** Task metrics from {@link MicrometerVardeObserver}. */
    @ConditionalOnClass({MeterRegistry.class, MicrometerVardeObserver.class})
    static class Metrics {
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean(MicrometerVardeObserver.class)
        MicrometerVardeObserver vardeMicrometerObserver(MeterRegistry meterRegistry) {
            return new MicrometerVardeObserver(meterRegistry);
        }
    }

    /** Task observations from {@link ObservationVardeObserver}. */
    @ConditionalOnClass({ObservationRegistry.class, ObservationVardeObserver.class})
    static class Observations {
        @Bean
        @ConditionalOnBean(ObservationRegistry.class)
        @ConditionalOnMissingBean(ObservationVardeObserver.class)
        ObservationVardeObserver vardeObservationObserver(ObservationRegistry observationRegistry) {
            return new ObservationVardeObserver(observationRegistry);
        }
    }

    /** Recurring schedule fire metrics from {@link MicrometerSchedulerObserver}. */
    @ConditionalOnClass({MeterRegistry.class, SchedulerObserver.class, MicrometerSchedulerObserver.class})
    @ConditionalOnProperty(prefix = "varde.recurring", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class RecurringMetrics {
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean(MicrometerSchedulerObserver.class)
        MicrometerSchedulerObserver vardeMicrometerSchedulerObserver(MeterRegistry meterRegistry) {
            return new MicrometerSchedulerObserver(meterRegistry);
        }
    }
}
