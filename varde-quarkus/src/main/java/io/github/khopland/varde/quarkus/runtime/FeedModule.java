package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedHandler;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedPublication;
import io.github.khopland.varde.feed.PoisonPolicy;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.quarkus.VardeFeedConfigurer;

import io.quarkus.arc.All;
import io.quarkus.arc.Unremovable;
import jakarta.annotation.Priority;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.enterprise.inject.Produces;
import jakarta.enterprise.inject.Reserve;
import jakarta.inject.Singleton;

/** Runs the {@link FeedHandler} beans, and publishes the {@link FeedPublication} beans. */
@Singleton
public final class FeedModule implements VardeModule {
    private static final RetryPolicy DEFAULT_RETRY =
        RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever();

    private final VardeFeeds feeds;
    private final Instance<FeedHandler<?>> handlers;
    private final Instance<FeedPublication<?>> publications;

    FeedModule(VardeFeeds feeds, @Any Instance<FeedHandler<?>> handlers, @Any Instance<FeedPublication<?>> publications) {
        this.feeds = feeds;
        this.handlers = handlers;
        this.publications = publications;
    }

    /** Makes the feeds. */
    @Singleton
    public static final class Producer {
        @Produces
        @Singleton
        @Reserve
        @Priority(0)
        @Unremovable
        VardeFeeds feeds(VardeConfig config, @All List<FeedObserver> beans, @All List<ObserverSource<FeedObserver>> more,
                         @All List<VardeFeedConfigurer> configurers) {
            VardeFeeds.Builder builder = VardeFeeds.builder()
                .autoStart(config.feed().autoStart())
                .keeperInterval(config.feed().keeperInterval())
                .observer(new RequestScopes())
                .defaultFeedOptions(options -> apply(config.feed().defaults(), options));
            List<FeedObserver> observers = new ArrayList<>(beans);
            more.forEach(source -> source.addTo(observers));
            observers.forEach(builder::observer);
            config.feed().feeds().forEach((name, from) -> builder.overrideFeedOptions(name, options -> apply(from, options)));
            configurers.forEach(configurer -> configurer.configure(builder));
            return builder.build();
        }
    }

    /** One request context for each page, as a feed can go on for long. */
    private static final class RequestScopes implements FeedObserver {
        @Override
        public Scope openPollScope(String feed, String partition, boolean replay) {
            return new RequestScope.Active()::close;
        }
    }

    private static void apply(VardeConfig.FeedOverride from, FeedOptions.Builder to) {
        from.pageSize().ifPresent(to::pageSize);
        from.pollInterval().ifPresent(to::pollInterval);
        from.concurrency().ifPresent(to::concurrency);
        from.poisonPolicy().ifPresent(policy -> to.poisonPolicy(PoisonPolicy.valueOf(policy.name())));
        from.startPaused().ifPresent(to::startPaused);
        from.dedupRetention().ifPresent(to::dedupRetention);
        from.dedupScope().ifPresent(scope -> to.dedupScope(DedupScope.valueOf(scope.name())));
        from.healthOnError().ifPresent(effect -> to.healthOnError(FeedHealthAction.valueOf(effect.name())));
        from.healthGracePeriod().ifPresent(to::healthGracePeriod);
        from.maxConsecutiveFailures().ifPresent(to::maxConsecutiveFailures);
        from.healthOnPause().ifPresent(effect -> to.healthOnPause(FeedHealthAction.valueOf(effect.name())));
        from.pauseGracePeriod().ifPresent(to::pauseGracePeriod);
        if (Overrides.isSet(from.retry())) {
            to.retryPolicy(Overrides.apply(from.retry(), Objects.requireNonNullElse(to.build().retryPolicy(), DEFAULT_RETRY)));
        }
    }

    @Override
    public void configure(Varde.Builder builder) {
        feeds.accept(builder);
    }

    @Override
    public void register() {
        handlers.forEach(feeds::register);
        publications.forEach(feeds::register);
    }
}
