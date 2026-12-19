package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Spring Boot Actuator {@link AbstractHealthIndicator} reporting {@link VardeFeeds} status,
 * per-feed partition counts, paused feeds/partitions, and max lag.
 *
 * <p>Respects each feed's {@link FeedHealthAction} ({@code DOWN}, {@code DEGRADED}, or
 * {@code IGNORE}) with {@link io.github.khopland.varde.feed.FeedOptions#healthGracePeriod()
 * healthGracePeriod}, and {@link FeedHealthAction} with
 * {@linkplain Feed#pauseGracePeriod() pauseGracePeriod} for whole-feed pauses and non-completed
 * paused partitions. Failing and paused partitions are always included in the health details
 * regardless of severity or grace period so operators can inspect them.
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
            builder.unknown()
                .withDetail("running", false)
                .withDetail("feeds", feeds.feeds().stream().map(Feed::name).toList());
            return;
        }
        Instant now = clock.instant();
        Map<String, Object> details = new LinkedHashMap<>();
        boolean anyDown = false;
        boolean anyDegraded = false;
        FeedAdmin admin = feeds.admin().withQueryTimeout(queryTimeout);
        for (Feed<?> feed : feeds.feeds()) {
            FeedStatus feedStatus = admin.feedStatus(feed.name());
            List<PartitionStatus> partitions = feedStatus.partitions();
            long paused = partitions.stream().filter(PartitionStatus::paused).count();
            long maxLag = partitions.stream()
                .map(PartitionStatus::lag)
                .filter(Objects::nonNull)
                .mapToLong(Long::longValue)
                .max()
                .orElse(-1L);
            Map<String, Object> info = new LinkedHashMap<>();
            info.put("source", feed.source().description());
            info.put("partitions", partitions.size());
            info.put("paused", paused);
            if (maxLag >= 0) {
                info.put("maxLag", maxLag);
            }
            FeedHealthAction errorPolicy = feed.healthOnError();
            Duration errorGrace = feed.healthGracePeriod();
            if (errorPolicy != FeedHealthAction.DOWN) {
                info.put("healthOnError", errorPolicy.name());
            }
            if (feedStatus.paused()) {
                info.put("feedPaused", true);
                if (feedStatus.pausedAt() != null) {
                    info.put("pausedAt", feedStatus.pausedAt().toString());
                }
                if (feedStatus.pausedReason() != null) {
                    info.put("pausedReason", feedStatus.pausedReason());
                }
                if (feedStatus.pausedBy() != null) {
                    info.put("pausedBy", feedStatus.pausedBy());
                }
            }

            Map<String, Object> failing = new LinkedHashMap<>();
            Map<String, Object> pausedPartitions = new LinkedHashMap<>();
            boolean feedPastErrorGrace = false;
            FeedHealthAction pausePolicy = feed.healthOnPause();
            Duration pauseGrace = feed.pauseGracePeriod();
            boolean pauseTriggered = feedStatus.paused() && isPastGrace(feedStatus.pausedAt(), now, pauseGrace);

            for (PartitionStatus p : partitions) {
                if (p.failing()) {
                    Map<String, Object> f = new LinkedHashMap<>();
                    f.put("since", String.valueOf(p.failingSince()));
                    f.put("failures", p.failures());
                    if (p.lastError() != null) {
                        f.put("error", p.lastError());
                    }
                    failing.put(p.partition(), f);
                    if (isPastGrace(p.failingSince(), now, errorGrace)) {
                        feedPastErrorGrace = true;
                    }
                }
                if (p.partitionPaused() && !p.completed()) {
                    Map<String, Object> pp = new LinkedHashMap<>();
                    if (p.pausedAt() != null) {
                        pp.put("since", p.pausedAt().toString());
                    }
                    if (p.pausedReason() != null) {
                        pp.put("reason", p.pausedReason());
                    }
                    if (p.pausedBy() != null) {
                        pp.put("by", p.pausedBy());
                    }
                    pausedPartitions.put(p.partition(), pp);
                    if (isPastGrace(p.pausedAt(), now, pauseGrace)) {
                        pauseTriggered = true;
                    }
                }
            }
            if (!failing.isEmpty()) {
                info.put("failing", failing);
                if (feedPastErrorGrace) {
                    if (errorPolicy == FeedHealthAction.DOWN) {
                        anyDown = true;
                    } else if (errorPolicy == FeedHealthAction.DEGRADED) {
                        anyDegraded = true;
                    }
                }
            }
            if (!pausedPartitions.isEmpty()) {
                info.put("pausedPartitions", pausedPartitions);
            }
            if (pauseTriggered && pausePolicy != FeedHealthAction.IGNORE) {
                info.put("pauseHealth", pausePolicy.name());
                if (pausePolicy == FeedHealthAction.DOWN) {
                    anyDown = true;
                } else {
                    anyDegraded = true;
                }
            }
            details.put(feed.name(), info);
        }
        // Use standard UP/DOWN statuses so SimpleStatusAggregator never lets an unknown
        // custom status code outrank DOWN; surface degraded state explicitly in details,
        // also while another feed is down.
        (anyDown ? builder.down() : builder.up())
            .withDetail("degraded", anyDegraded)
            .withDetail("running", true)
            .withDetail("feeds", details);
    }

    private static boolean isPastGrace(@Nullable Instant since, Instant now, Duration grace) {
        if (grace.isZero() || since == null) {
            return true;
        }
        return Duration.between(since, now).compareTo(grace) >= 0;
    }
}
