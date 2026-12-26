package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.feed.FeedObserver;
import io.github.khopland.varde.feed.VardeFeeds;
import io.github.khopland.varde.micrometer.MicrometerFeedObserver;
import io.github.khopland.varde.micrometer.VardeFeedMetrics;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Singleton;
import org.jspecify.annotations.Nullable;

/** Metrics and gauges of feeds. */
@Singleton
public final class FeedMetricsModule implements VardeModule, ObserverSource<FeedObserver> {
    private final VardeConfig.Metrics config;
    private final MeterRegistry registry;
    private final Instance<VardeFeeds> feeds;
    private @Nullable VardeFeedMetrics gauges;

    FeedMetricsModule(VardeConfig config, MeterRegistry registry, Instance<VardeFeeds> feeds) {
        this.config = config.metrics();
        this.registry = registry;
        this.feeds = feeds;
    }

    @Override
    public void addTo(List<FeedObserver> observers) {
        if (observers.stream().noneMatch(MicrometerFeedObserver.class::isInstance)) {
            observers.add(new MicrometerFeedObserver(registry));
        }
    }

    @Override
    public void start(Varde varde) {
        if (config.queueGaugesEnabled()) {
            VardeFeedMetrics.Builder builder = VardeFeedMetrics.builder(feeds.get())
                .refreshInterval(config.queueRefreshInterval())
                .queryTimeout(config.queueQueryTimeout())
                .backoffFactor(config.queueBackoffFactor());
            config.queueMaxRefreshInterval().ifPresent(builder::maxRefreshInterval);
            gauges = builder.build();
            gauges.bindTo(registry);
        }
    }

    @Override
    public void stop() {
        if (gauges != null) {
            gauges.close();
        }
    }
}
