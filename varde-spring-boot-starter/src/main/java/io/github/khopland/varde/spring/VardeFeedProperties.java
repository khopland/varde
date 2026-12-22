package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.Map;

import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.PoisonPolicy;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Configuration properties for {@code varde-feed} under {@code varde.feed.*}.
 *
 * @param enabled        whether to run feeds
 * @param autoStart      whether feeds start with the engine
 * @param keeperInterval how often new partitions are looked for and old rows are deleted
 * @param defaults       options of every feed
 * @param feeds          options by feed, over the feed's own and {@code defaults}
 */
@ConfigurationProperties(prefix = "varde.feed")
public record VardeFeedProperties(
    @DefaultValue("true") boolean enabled,
    @DefaultValue("true") boolean autoStart,
    @DefaultValue("1m") Duration keeperInterval,
    @DefaultValue FeedOverride defaults,
    @DefaultValue Map<String, FeedOverride> feeds
) {

    /**
     * Options that are set, under {@code varde.feed.defaults.*} and {@code varde.feed.feeds.<name>.*}.
     *
     * @param pageSize               entries to read at once
     * @param pollInterval           how long to wait when there is nothing to read
     * @param concurrency            partitions read at once on each node
     * @param poisonPolicy           what to do with an entry whose handling keeps failing
     * @param startPaused            whether the feed is paused when it is new
     * @param dedupRetention         how long the deduplication keys of a feed are remembered after they were last seen
     * @param dedupScope             deduplication scope: {@code PERSISTENT} (default) or {@code RUN}
     * @param healthOnError          how failing partitions affect Actuator health: {@code DOWN} (default), {@code DEGRADED}, or {@code IGNORE}
     * @param healthGracePeriod      how long a partition may fail before affecting Actuator health
     * @param maxConsecutiveFailures pauses a partition after this many polls in a row have failed ({@code 0} never does)
     * @param retry                  the wait after a failed poll
     * @param healthOnPause          how a paused feed or partition affects Actuator health: {@code IGNORE} (default), {@code DEGRADED}, or {@code DOWN}
     * @param pauseGracePeriod       how long a pause is tolerated before {@code healthOnPause} takes effect
     */
    public record FeedOverride(
        @Nullable Integer pageSize,
        @Nullable Duration pollInterval,
        @Nullable Integer concurrency,
        @Nullable PoisonPolicy poisonPolicy,
        @Nullable Boolean startPaused,
        @Nullable Duration dedupRetention,
        @Nullable DedupScope dedupScope,
        @Nullable FeedHealthAction healthOnError,
        @Nullable Duration healthGracePeriod,
        @Nullable Integer maxConsecutiveFailures,
        @DefaultValue @NestedConfigurationProperty VardeProperties.RetryOverride retry,
        @Nullable FeedHealthAction healthOnPause,
        @Nullable Duration pauseGracePeriod
    ) {}
}
