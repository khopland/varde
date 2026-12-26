package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.workflow.WorkflowObserver;
import io.github.khopland.varde.micrometer.MicrometerFeedObserver;
import io.github.khopland.varde.micrometer.MicrometerWorkflowObserver;
import io.github.khopland.varde.micrometer.MicrometerSchedulerObserver;
import io.github.khopland.varde.micrometer.MicrometerVardeObserver;
import io.github.khopland.varde.micrometer.ObservationFeedObserver;
import io.github.khopland.varde.micrometer.ObservationWorkflowObserver;
import io.github.khopland.varde.micrometer.ObservationVardeObserver;
import io.github.khopland.varde.opentelemetry.OpenTelemetryVardeObserver;
import io.github.khopland.varde.recurring.SchedulerObserver;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.OpenTelemetry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Registers the {@code varde-micrometer} observers, so Varde and its feeds report to Micrometer metrics and
 * observations, and the {@code varde-opentelemetry} one, which traces with an {@code OpenTelemetry} bean. Each needs
 * its registry bean; the feed observers also need {@code varde-feed}. They are registered before Varde and its feeds are
 * built, which pick them up.
 *
 * <p>The nested classes carry no {@code @Configuration}, so component scanning of this package never picks them up
 * ahead of the auto-configurations whose beans they need.
 */
@AutoConfiguration(
    before = {
        VardeAutoConfiguration.class,
        VardeFeedAutoConfiguration.class,
        VardeWorkflowAutoConfiguration.class,
        VardeRecurringAutoConfiguration.class
    },
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration",
        "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration",
        "org.springframework.boot.opentelemetry.autoconfigure.OpenTelemetrySdkAutoConfiguration"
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

    /** Feed poll metrics from {@link MicrometerFeedObserver}. */
    @ConditionalOnClass({MeterRegistry.class, FeedObserver.class, MicrometerFeedObserver.class})
    @ConditionalOnProperty(prefix = "varde.feed", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class FeedMetrics {
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean(MicrometerFeedObserver.class)
        MicrometerFeedObserver vardeMicrometerFeedObserver(MeterRegistry meterRegistry) {
            return new MicrometerFeedObserver(meterRegistry);
        }
    }

    /** Feed poll observations from {@link ObservationFeedObserver}. */
    @ConditionalOnClass({ObservationRegistry.class, FeedObserver.class, ObservationFeedObserver.class})
    @ConditionalOnProperty(prefix = "varde.feed", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class FeedObservations {
        @Bean
        @ConditionalOnBean(ObservationRegistry.class)
        @ConditionalOnMissingBean(ObservationFeedObserver.class)
        ObservationFeedObserver vardeObservationFeedObserver(ObservationRegistry observationRegistry) {
            return new ObservationFeedObserver(observationRegistry);
        }
    }

    /** Workflow activation and step metrics from {@link MicrometerWorkflowObserver}. */
    @ConditionalOnClass({MeterRegistry.class, WorkflowObserver.class, MicrometerWorkflowObserver.class})
    @ConditionalOnProperty(prefix = "varde.workflow", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class FlowMetrics {
        @Bean
        @ConditionalOnBean(MeterRegistry.class)
        @ConditionalOnMissingBean(MicrometerWorkflowObserver.class)
        MicrometerWorkflowObserver vardeMicrometerWorkflowObserver(MeterRegistry meterRegistry) {
            return new MicrometerWorkflowObserver(meterRegistry);
        }
    }

    /** Workflow activation and step observations from {@link ObservationWorkflowObserver}. */
    @ConditionalOnClass({ObservationRegistry.class, WorkflowObserver.class, ObservationWorkflowObserver.class})
    @ConditionalOnProperty(prefix = "varde.workflow", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class FlowObservations {
        @Bean
        @ConditionalOnBean(ObservationRegistry.class)
        @ConditionalOnMissingBean(ObservationWorkflowObserver.class)
        ObservationWorkflowObserver vardeObservationWorkflowObserver(ObservationRegistry observationRegistry) {
            return new ObservationWorkflowObserver(observationRegistry);
        }
    }

    /**
     * Task spans from {@link OpenTelemetryVardeObserver}, when the application has {@code varde-opentelemetry} and an
     * {@link OpenTelemetry} bean. {@code varde.opentelemetry.enabled=false} turns it off, for example where Micrometer
     * Observation already traces Varde into the same backend.
     */
    @ConditionalOnClass({OpenTelemetry.class, OpenTelemetryVardeObserver.class})
    @ConditionalOnProperty(prefix = "varde.opentelemetry", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class OpenTelemetryTracing {
        @Bean
        @ConditionalOnBean(OpenTelemetry.class)
        @ConditionalOnMissingBean(OpenTelemetryVardeObserver.class)
        OpenTelemetryVardeObserver vardeOpenTelemetryObserver(OpenTelemetry openTelemetry, VardeProperties properties) {
            return OpenTelemetryVardeObserver.create(openTelemetry, properties.getHeaders().baggageKeys());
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
