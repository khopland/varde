package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.context.annotation.Bean;

/**
 * Registers {@link VardeFeedHealthIndicator} when Actuator health support and {@code varde-feed}
 * are on the classpath.
 */
@AutoConfiguration(after = {VardeAutoConfiguration.class, VardeFeedAutoConfiguration.class})
@ConditionalOnClass({AbstractHealthIndicator.class, VardeFeeds.class})
@ConditionalOnBean(VardeFeeds.class)
public class VardeFeedHealthAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(VardeFeedHealthIndicator.class)
    public VardeFeedHealthIndicator vardeFeedHealthIndicator(VardeFeeds feeds) {
        return new VardeFeedHealthIndicator(feeds);
    }
}
