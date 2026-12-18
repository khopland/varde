package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.micrometer.MicrometerFeedObserver;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link MicrometerFeedObserver} when Micrometer, {@code varde-feed}, and a {@link MeterRegistry}
 * are available.
 */
@AutoConfiguration(
    before = VardeFeedAutoConfiguration.class,
    afterName = {
        "org.springframework.boot.micrometer.metrics.autoconfigure.MetricsAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.CompositeMeterRegistryAutoConfiguration",
        "org.springframework.boot.micrometer.metrics.autoconfigure.export.simple.SimpleMetricsExportAutoConfiguration"
    }
)
@ConditionalOnClass({MeterRegistry.class, FeedObserver.class, MicrometerFeedObserver.class})
@ConditionalOnBean(MeterRegistry.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.feed.enabled"}, havingValue = "true", matchIfMissing = true)
public class VardeFeedMicrometerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MicrometerFeedObserver.class)
    public MicrometerFeedObserver vardeMicrometerFeedObserver(MeterRegistry meterRegistry) {
        return new MicrometerFeedObserver(meterRegistry);
    }
}
