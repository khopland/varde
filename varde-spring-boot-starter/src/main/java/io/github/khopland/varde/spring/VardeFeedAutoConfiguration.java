package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Locale;
import javax.sql.DataSource;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedHealthOnError;
import io.github.khopland.varde.feed.FeedHealthOnPause;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

/**
 * Auto-configures {@link VardeFeeds} when {@code varde-feed} is on the classpath, registering all
 * {@link FeedHandler}, {@link FeedPublication}, and {@link FeedObserver} beans and wiring feed
 * lifecycle and YAML overrides onto {@code Varde.Builder}. Each {@code PublishedFeed} interface in the
 * application's packages becomes a bean that appends to it.
 */
@AutoConfiguration(
    before = VardeAutoConfiguration.class,
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration"
)
@ConditionalOnClass(VardeFeeds.class)
@ConditionalOnBean(DataSource.class)
@ConditionalOnProperty(name = {"varde.enabled", "varde.feed.enabled"}, havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(VardeProperties.class)
@Import(PublishedFeedRegistrar.class)
public class VardeFeedAutoConfiguration {

    private static final RetryPolicy DEFAULT_FEED_RETRY =
        RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever();

    @Bean
    @ConditionalOnMissingBean
    public VardeFeeds vardeFeeds(VardeProperties properties, ObjectProvider<FeedObserver> observers) {
        VardeProperties.Feed cfg = properties.getFeed();
        VardeFeeds.Builder builder = VardeFeeds.builder()
            .autoStart(cfg.isAutoStart())
            .migrateSchema(cfg.resolveMigrateSchema(properties.isMigrateSchema()))
            .keeperInterval(cfg.getKeeperInterval())
            .startNewFeedsPaused(cfg.isStartNewFeedsPaused());
        observers.orderedStream().forEach(builder::observer);
        builder.defaultFeedOptions(opts -> applyOverride(cfg.getDefaults(), opts));
        cfg.getFeeds().forEach((name, override) ->
            builder.overrideFeedOptions(name, opts -> applyOverride(override, opts)));
        return builder.build();
    }

    @Bean
    public SmartInitializingSingleton vardeFeedHandlerRegistrar(
        VardeFeeds feeds,
        ObjectProvider<FeedHandler<?>> feedHandlers,
        ObjectProvider<FeedPublication<?>> publications
    ) {
        return () -> {
            feedHandlers.orderedStream().forEach(feeds::register);
            publications.orderedStream().forEach(feeds::register);
        };
    }

    @Bean
    public VardeConfigurer vardeFeedsConfigurer(VardeFeeds feeds) {
        return feeds::configure;
    }

    private static void applyOverride(VardeProperties.FeedOverride override, FeedOptions.Builder b) {
        if (override.getPageSize() != null) {
            b.pageSize(override.getPageSize());
        }
        if (override.getPollInterval() != null) {
            b.pollInterval(override.getPollInterval());
        }
        if (override.getConcurrency() != null) {
            b.concurrency(override.getConcurrency());
        }
        if (override.getPoisonPolicy() != null && !override.getPoisonPolicy().isBlank()) {
            b.poisonPolicy(PoisonPolicy.valueOf(override.getPoisonPolicy().trim().toUpperCase(Locale.ROOT).replace('-', '_')));
        }
        if (override.getStartPaused() != null) {
            b.startPaused(override.getStartPaused());
        }
        if (override.getDedupRetention() != null) {
            b.dedupRetention(override.getDedupRetention());
        }
        if (override.getDedupScope() != null && !override.getDedupScope().isBlank()) {
            b.dedupScope(DedupScope.valueOf(override.getDedupScope().trim().toUpperCase(Locale.ROOT).replace('-', '_')));
        }
        if (override.getHealthOnError() != null && !override.getHealthOnError().isBlank()) {
            b.healthOnError(FeedHealthOnError.valueOf(override.getHealthOnError().trim().toUpperCase(Locale.ROOT).replace('-', '_')));
        }
        if (override.getHealthGracePeriod() != null) {
            b.healthGracePeriod(override.getHealthGracePeriod());
        }
        if (override.getMaxConsecutiveFailures() != null) {
            b.maxConsecutiveFailures(override.getMaxConsecutiveFailures());
        }
        if (override.getRetry().hasAnyOverride()) {
            RetryPolicy existing = b.build().retryPolicy();
            b.retryPolicy(override.getRetry().applyTo(existing != null ? existing : DEFAULT_FEED_RETRY));
        }
        if (override.getHealthOnPause() != null && !override.getHealthOnPause().isBlank()) {
            b.healthOnPause(FeedHealthOnPause.valueOf(
                override.getHealthOnPause().trim().toUpperCase(Locale.ROOT).replace('-', '_')));
        }
        if (override.getPauseGracePeriod() != null) {
            b.pauseGracePeriod(override.getPauseGracePeriod());
        }
    }
}
