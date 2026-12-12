package io.github.khopland.varde.spring;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;

/**
 * Spring Boot Actuator {@link AbstractHealthIndicator} reporting {@link VardeFeeds} status,
 * per-feed partition counts, paused partitions, and max lag.
 */
public final class VardeFeedHealthIndicator extends AbstractHealthIndicator {

    private final VardeFeeds feeds;

    public VardeFeedHealthIndicator(VardeFeeds feeds) {
        super("Varde feeds health check failed");
        this.feeds = Objects.requireNonNull(feeds, "feeds");
    }

    @Override
    protected void doHealthCheck(Health.Builder builder) {
        if (!feeds.isRunning()) {
            builder.unknown()
                .withDetail("running", false)
                .withDetail("feeds", feeds.feeds().stream().map(Feed::name).toList());
            return;
        }
        Map<String, Object> details = new LinkedHashMap<>();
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
            details.put(feed.name(), info);
        }
        builder.up()
            .withDetail("running", true)
            .withDetail("feeds", details);
    }
}
