package io.github.khopland.varde.quarkus.runtime;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.FeedOptions;
import io.github.khopland.varde.feed.FeedStatus;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import io.smallrye.health.api.Wellness;
import jakarta.inject.Singleton;
import org.eclipse.microprofile.health.HealthCheck;
import org.eclipse.microprofile.health.HealthCheckResponse;
import org.eclipse.microprofile.health.HealthCheckResponseBuilder;
import org.jspecify.annotations.Nullable;

/**
 * Down while a feed has failed, or been paused, for longer than its options allow. That is no reason to send this node no
 * requests, or to restart it, so it is a wellness check.
 */
@Wellness
@Singleton
public final class FeedHealthCheck implements HealthCheck {
    private final VardeFeeds feeds;

    FeedHealthCheck(VardeFeeds feeds) {
        this.feeds = feeds;
    }

    @Override
    public HealthCheckResponse call() {
        HealthCheckResponseBuilder answer = HealthCheckResponse.named("Varde feeds").up().withData("running", feeds.isRunning());
        if (!feeds.isRunning()) {
            return answer.build();
        }
        Map<String, FeedStatus> statuses = feeds.admin().withQueryTimeout(Duration.ofSeconds(5)).statuses().stream()
            .collect(Collectors.toMap(FeedStatus::feed, Function.identity()));
        Set<FeedHealthAction> effects = EnumSet.noneOf(FeedHealthAction.class);
        Instant now = Instant.now();
        for (Feed<?> feed : feeds.feeds()) {
            FeedStatus status = statuses.get(feed.name());
            if (status != null) {
                answer.withData(feed.name(), check(feed.options(), status, now, effects));
            }
        }
        return answer.withData("degraded", effects.contains(FeedHealthAction.DEGRADED))
            .status(!effects.contains(FeedHealthAction.DOWN)).build();
    }

    /** Says how the feed is, and adds to {@code effects} what that does to the health. */
    private static String check(FeedOptions options, FeedStatus status, Instant now, Set<FeedHealthAction> effects) {
        List<PartitionStatus> failing = status.partitions().stream().filter(PartitionStatus::failing).toList();
        List<PartitionStatus> paused = status.partitions().stream().filter(p -> p.partitionPaused() && !p.completed()).toList();
        if (failing.stream().anyMatch(p -> isPast(options.healthGracePeriod(), p.failingSince(), now))) {
            effects.add(options.healthOnError());
        }
        if ((status.paused() && isPast(options.pauseGracePeriod(), status.pausedAt(), now))
            || paused.stream().anyMatch(p -> isPast(options.pauseGracePeriod(), p.pausedAt(), now))) {
            effects.add(options.healthOnPause());
        }
        StringBuilder text = new StringBuilder(status.partitions().size() + " partitions");
        if (status.paused()) {
            text.append(", paused");
        }
        failing.forEach(p -> text.append("; ").append(p.partition()).append(" has failed since ").append(p.failingSince())
            .append(": ").append(p.lastError()));
        paused.forEach(p -> text.append("; ").append(p.partition()).append(" is paused since ").append(p.pausedAt()));
        return text.toString();
    }

    private static boolean isPast(Duration grace, @Nullable Instant since, Instant now) {
        return grace.isZero() || since == null || Duration.between(since, now).compareTo(grace) >= 0;
    }
}
