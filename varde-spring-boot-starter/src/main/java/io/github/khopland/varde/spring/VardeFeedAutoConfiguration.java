package io.github.khopland.varde.spring;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures {@link VardeFeeds} when {@code varde-feed} is on the classpath, collecting every
 * {@link Feed} bean and registering its poll topics and lifecycle on {@code Varde.Builder}.
 */
@AutoConfiguration(before = VardeAutoConfiguration.class)
@ConditionalOnClass(VardeFeeds.class)
@ConditionalOnProperty(prefix = "varde.feed", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
public class VardeFeedAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public VardeFeeds vardeFeeds(VardeProperties properties,
                                 ObjectProvider<Feed<?>> feedBeans,
                                 ObjectProvider<FeedConfigurer> feedConfigurers) {
        VardeProperties.Feed cfg = properties.getFeed();
        VardeFeeds.Builder builder = VardeFeeds.builder()
            .autoStart(cfg.isAutoStart())
            .migrateSchema(cfg.resolveMigrateSchema(properties.isMigrateSchema()))
            .keeperInterval(cfg.getKeeperInterval());
        feedBeans.orderedStream().forEach(builder::feed);
        feedConfigurers.orderedStream().forEach(configurer -> configurer.configure(builder));
        return builder.build();
    }

    @Bean
    public VardeConfigurer vardeFeedsConfigurer(VardeFeeds feeds) {
        return feeds::configure;
    }
}
