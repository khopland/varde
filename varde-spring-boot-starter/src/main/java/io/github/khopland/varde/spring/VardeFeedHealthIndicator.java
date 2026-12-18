package io.github.khopland.varde.spring;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedHealthOnError;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;

/**
 * Spring Boot Actuator {@link AbstractHealthIndicator} reporting {@link VardeFeeds} status,
 * per-feed partition counts, paused partitions, and max lag.
 *
 * <p>Respects each feed's {@link FeedHealthOnError} ({@code DOWN}, {@code DEGRADED}, or
 * {@code IGNORE}) and {@link io.github.khopland.varde.feed.FeedOptions#healthGracePeriod()
 * healthGracePeriod}. Failing partitions are always included in the health details regardless of
 * severity or grace period so operators can inspect them.
 */
public final class VardeFeedHealthIndicator extends AbstractHealthIndicator {

    /** Custom Actuator status used when a feed configured with {@link FeedHealthOnError#DEGRADED} is failing. */
    public static final Status DEGRADED = new Status("DEGRADED");

    private final VardeFeeds feeds;
    private final InstantSource clock;

    public VardeFeedHealthIndicator(VardeFeeds feeds) {
        this(feeds, InstantSource.system());
    }

    public VardeFeedHealthIndicator(VardeFeeds feeds, InstantSource clock) {
        super("Varde feeds health check failed");
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        this.clock = Objects.requireNonNull(clock, "clock");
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
        for (Feed<?> feed : feeds.feeds()) {
            List<PartitionStatus> partitions = feeds.status(feed.name());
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
            FeedHealthOnError policy = feed.healthOnError();
            Duration grace = feed.healthGracePeriod();
            if (policy != FeedHealthOnError.DOWN) {
                info.put("healthOnError", policy.name());
            }
            Map<String, Object> failing = new LinkedHashMap<>();
            boolean feedPastGrace = false;
            for (PartitionStatus p : partitions) {
                if (p.failing()) {
                    Map<String, Object> f = new LinkedHashMap<>();
                    f.put("since", String.valueOf(p.failingSince()));
                    f.put("failures", p.failures());
                    if (p.lastError() != null) {
                        f.put("error", p.lastError());
                    }
                    failing.put(p.partition(), f);
                    if (isPastGrace(p.failingSince(), now, grace)) {
                        feedPastGrace = true;
                    }
                }
            }
            if (!failing.isEmpty()) {
                info.put("failing", failing);
                if (feedPastGrace) {
                    if (policy == FeedHealthOnError.DOWN) {
                        anyDown = true;
                    } else if (policy == FeedHealthOnError.DEGRADED) {
                        anyDegraded = true;
                    }
                }
            }
            details.put(feed.name(), info);
        }
        Health.Builder statusBuilder = anyDown
            ? builder.down()
            : (anyDegraded ? builder.status(DEGRADED) : builder.up());
        statusBuilder
            .withDetail("running", true)
            .withDetail("feeds", details);
    }

    private static boolean isPastGrace(@Nullable Instant failingSince, Instant now, Duration grace) {
        if (grace.isZero() || failingSince == null) {
            return true;
        }
        return Duration.between(failingSince, now).compareTo(grace) >= 0;
    }
}
