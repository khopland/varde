package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Consumer;
import javax.sql.DataSource;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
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
@EnableConfigurationProperties({VardeProperties.class, VardeFeedProperties.class})
@Import(PublishedFeedRegistrar.class)
public class VardeFeedAutoConfiguration {

    private static final RetryPolicy DEFAULT_FEED_RETRY =
        RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever();

    @Bean
    @ConditionalOnMissingBean
    public VardeFeeds vardeFeeds(
        VardeFeedProperties cfg,
        ObjectProvider<FeedObserver> observers,
        ObjectProvider<VardeFeedConfigurer> configurers
    ) {
        VardeFeeds.Builder builder = VardeFeeds.builder()
            .autoStart(cfg.autoStart())
            .keeperInterval(cfg.keeperInterval());
        observers.orderedStream().forEach(builder::observer);
        builder.defaultFeedOptions(opts -> applyOverride(cfg.defaults(), opts));
        cfg.feeds().forEach((name, override) ->
            builder.overrideFeedOptions(name, opts -> applyOverride(override, opts)));
        configurers.orderedStream().forEach(configurer -> configurer.configure(builder));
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
        return feeds::accept;
    }

    private static void applyOverride(VardeFeedProperties.FeedOverride from, FeedOptions.Builder to) {
        ifSet(from.pageSize(), to::pageSize);
        ifSet(from.pollInterval(), to::pollInterval);
        ifSet(from.concurrency(), to::concurrency);
        ifSet(from.poisonPolicy(), to::poisonPolicy);
        ifSet(from.startPaused(), to::startPaused);
        ifSet(from.dedupRetention(), to::dedupRetention);
        ifSet(from.dedupScope(), to::dedupScope);
        ifSet(from.healthOnError(), to::healthOnError);
        ifSet(from.healthGracePeriod(), to::healthGracePeriod);
        ifSet(from.maxConsecutiveFailures(), to::maxConsecutiveFailures);
        ifSet(from.healthOnPause(), to::healthOnPause);
        ifSet(from.pauseGracePeriod(), to::pauseGracePeriod);
        if (from.retry().hasAnyOverride()) {
            to.retryPolicy(from.retry().applyTo(Objects.requireNonNullElse(to.build().retryPolicy(), DEFAULT_FEED_RETRY)));
        }
    }

    private static <T> void ifSet(@Nullable T value, Consumer<? super T> option) {
        if (value != null) {
            option.accept(value);
        }
    }
}
