package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Actuator health of {@link VardeFeeds}: each feed's partitions, pauses, failures and largest lag.
 *
 * <p>A partition that has failed for longer than {@link FeedOptions#healthGracePeriod()} has the effect of
 * {@link FeedOptions#healthOnError()}, and a feed or partition paused for longer than {@link FeedOptions#pauseGracePeriod()}
 * that of {@link FeedOptions#healthOnPause()}. The details have them in any case.
 */
public final class VardeFeedHealthIndicator extends AbstractHealthIndicator {

    /** How long one health query may run, so a locked or slow database can't hang the health endpoint. */
    private static final Duration QUERY_TIMEOUT = Duration.ofSeconds(5);

    private final VardeFeeds feeds;
    private final InstantSource clock;
    private final Duration queryTimeout;

    public VardeFeedHealthIndicator(VardeFeeds feeds) {
        this(feeds, InstantSource.system());
    }

    public VardeFeedHealthIndicator(VardeFeeds feeds, InstantSource clock) {
        this(feeds, clock, QUERY_TIMEOUT);
    }

    VardeFeedHealthIndicator(VardeFeeds feeds, InstantSource clock, Duration queryTimeout) {
        super("Varde feeds health check failed");
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        if (!feeds.isRunning()) {
            builder.unknown().withDetail("running", false).withDetail("feeds", feeds.feeds().stream().map(Feed::name).toList());
            return;
        }
        Instant now = clock.instant();
        Set<FeedHealthAction> effects = EnumSet.noneOf(FeedHealthAction.class);
        Map<String, Object> details = new LinkedHashMap<>();
        Map<String, FeedStatus> statuses = feeds.admin().withQueryTimeout(queryTimeout).statuses().stream()
            .collect(Collectors.toMap(FeedStatus::feed, Function.identity()));
        for (Feed<?> feed : feeds.feeds()) {
            details.put(feed.name(), check(feed, Objects.requireNonNull(statuses.get(feed.name())), now, effects));
        }
        // Use standard UP/DOWN statuses so SimpleStatusAggregator never lets an unknown
        // custom status code outrank DOWN; surface degraded state explicitly in details,
        // also while another feed is down.
        (effects.contains(FeedHealthAction.DOWN) ? builder.down() : builder.up())
            .withDetail("degraded", effects.contains(FeedHealthAction.DEGRADED))
            .withDetail("running", true)
            .withDetail("feeds", details);
    }

    /** Returns the feed's details, and adds to {@code effects} what its state does to the health. */
    private static Map<String, Object> check(Feed<?> feed, FeedStatus status, Instant now, Set<FeedHealthAction> effects) {
        FeedOptions options = feed.options();
        Map<String, Object> failing = new LinkedHashMap<>();
        Map<String, Object> paused = new LinkedHashMap<>();
        boolean failed = false;
        boolean stopped = status.paused() && isPast(options.pauseGracePeriod(), status.pausedAt(), now);
        for (PartitionStatus p : status.partitions()) {
            if (p.failing()) {
                failing.put(p.partition(), details("since", p.failingSince(), "failures", p.failures(), "error", p.lastError()));
                failed |= isPast(options.healthGracePeriod(), p.failingSince(), now);
            }
            if (p.partitionPaused() && !p.completed()) {
                paused.put(p.partition(), details("since", p.pausedAt(), "reason", p.pausedReason(), "by", p.pausedBy()));
                stopped |= isPast(options.pauseGracePeriod(), p.pausedAt(), now);
            }
        }
        if (failed) {
            effects.add(options.healthOnError());
        }
        if (stopped) {
            effects.add(options.healthOnPause());
        }
        return details(
            "source", feed.source().description(),
            "partitions", status.partitions().size(),
            "paused", status.partitions().stream().filter(PartitionStatus::paused).count(),
            "maxLag", status.partitions().stream().map(PartitionStatus::lag).filter(Objects::nonNull).max(Long::compare).orElse(null),
            "healthOnError", options.healthOnError() != FeedHealthAction.DOWN ? options.healthOnError().name() : null,
            "feedPaused", status.paused() ? true : null,
            "pausedAt", status.pausedAt(),
            "pausedReason", status.pausedReason(),
            "pausedBy", status.pausedBy(),
            "failing", failing.isEmpty() ? null : failing,
            "pausedPartitions", paused.isEmpty() ? null : paused,
            "pauseHealth", stopped && options.healthOnPause() != FeedHealthAction.IGNORE ? options.healthOnPause().name() : null);
    }

    /** Names and values in turn; those without a value are left out. */
    private static Map<String, Object> details(@Nullable Object... pairs) {
        Map<String, Object> details = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            Object value = pairs[i + 1];
            if (value != null) {
                details.put(String.valueOf(pairs[i]), value instanceof Instant ? value.toString() : value);
            }
        }
        return details;
    }

    private static boolean isPast(Duration grace, @Nullable Instant since, Instant now) {
        return grace.isZero() || since == null || Duration.between(since, now).compareTo(grace) >= 0;
    }
}
