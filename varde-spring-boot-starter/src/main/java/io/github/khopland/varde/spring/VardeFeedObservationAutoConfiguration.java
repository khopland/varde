package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.micrometer.ObservationFeedObserver;

import io.micrometer.observation.ObservationRegistry;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link ObservationFeedObserver} when Micrometer Observation, {@code varde-feed}, and an
 * {@link ObservationRegistry} bean are available.
 */
@AutoConfiguration(
    before = VardeFeedAutoConfiguration.class,
    afterName = "org.springframework.boot.micrometer.observation.autoconfigure.ObservationAutoConfiguration"
)
@ConditionalOnClass({ObservationRegistry.class, FeedObserver.class, ObservationFeedObserver.class})
@ConditionalOnBean(ObservationRegistry.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.feed.enabled"}, havingValue = "true", matchIfMissing = true)
public class VardeFeedObservationAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(ObservationFeedObserver.class)
    public ObservationFeedObserver vardeObservationFeedObserver(ObservationRegistry observationRegistry) {
        return new ObservationFeedObserver(observationRegistry);
    }
}
