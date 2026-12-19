package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.FeedAdmin;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;

/**
 * Micrometer {@link MeterBinder} exposing cached per-partition gauges for {@link VardeFeeds}:
 * {@code varde.feed.lag}, {@code varde.feed.paused}, {@code varde.feed.failing},
 * {@code varde.feed.failures}, {@code varde.feed.items.ingested}, {@code varde.feed.items.rejected},
 * and {@code varde.feed.cursor.age.seconds}. Alert on {@code varde.feed.failing > 0}: a halted
 * lane makes no progress until a fix is deployed or the failing delivery is skipped.
 *
 * <p>The partition snapshot is refreshed on a daemon thread with adaptive backoff, like
 * {@link VardeQueueMetrics}, so scrapes only read memory. Partition gauges are registered as
 * partitions are found, so a binder bound before the feeds start (as under Spring Boot) still
 * picks their partitions up once they run. Each query runs with a timeout, like the queue's and flow's metrics,
 * so a slow database fails a refresh instead of holding its thread. {@link #close()} stops the refresh thread.
 */
public final class VardeFeedMetrics implements MeterBinder, AutoCloseable {

    /** Shortest interval between background refreshes; a shorter {@code refreshInterval} is raised to it. */
    static final Duration MIN_REFRESH_INTERVAL = Duration.ofSeconds(1);

    private record Key(String feed, String partition) {}

    /** The partitions' status and the database time it was read at, which their ages are measured against. */
    private record Snapshot(Map<Key, PartitionStatus> partitions, Instant takenAt) {
        static final Snapshot EMPTY = new Snapshot(Map.of(), Instant.EPOCH);
    }

    private final VardeFeeds feeds;
    private final BackgroundGaugeBinder<Key, Snapshot> binder;

    public VardeFeedMetrics(VardeFeeds feeds) {
        this(feeds, VardeQueueMetrics.DEFAULT_REFRESH_INTERVAL);
    }

    /**
     * @param refreshInterval base interval between background refreshes; values below one second are raised to it
     */
    public VardeFeedMetrics(VardeFeeds feeds, Duration refreshInterval) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        Duration interval = backgroundInterval(refreshInterval);
        this.binder = new BackgroundGaugeBinder<>(
            "feed",
            new FeedSource(),
            Snapshot.EMPTY,
            interval,
            VardeQueueMetrics.DEFAULT_BACKOFF_FACTOR,
            BackgroundGaugeBinder.maxDuration(VardeQueueMetrics.DEFAULT_MAX_REFRESH_INTERVAL, interval),
            System::nanoTime
        );
    }

    static Duration backgroundInterval(Duration refreshInterval) {
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        if (refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be >= 0");
        }
        return BackgroundGaugeBinder.maxDuration(refreshInterval, MIN_REFRESH_INTERVAL);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        binder.bindTo(registry);
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered partitions. */
    public void refresh() {
        binder.refreshNow();
    }

    /** Stops the background refresh thread; gauges keep the last snapshot. */
    @Override
    public void close() {
        binder.close();
    }

    private final class FeedSource implements BackgroundGaugeBinder.Source<Key, Snapshot> {

        @Override
        public @Nullable Snapshot load(Snapshot previous) {
            if (!feeds.isRunning()) {
                return null;
            }
            FeedAdmin admin = feeds.admin().withQueryTimeout(VardeQueueMetrics.DEFAULT_QUERY_TIMEOUT);
            Instant takenAt = admin.databaseNow();
            Map<Key, PartitionStatus> map = new LinkedHashMap<>();
            for (Feed<?> feed : feeds.feeds()) {
                for (PartitionStatus st : admin.status(feed.name())) {
                    map.put(new Key(st.feed(), st.partition()), st);
                }
            }
            return new Snapshot(Map.copyOf(map), takenAt);
        }

        @Override
        public Collection<Key> keys(Snapshot snapshot) {
            return snapshot.partitions().keySet();
        }

        @Override
        public void registerFixedGauges(MeterRegistry registry) {
            Gauge.builder("varde.feed.count", feeds, f -> f.feeds().size())
                .description("Number of registered Varde feeds")
                .strongReference(true)
                .register(registry);
        }

        @Override
        public void registerGauges(MeterRegistry registry, Key key) {
            registerPartitionGauges(registry, key);
        }
    }

    private void registerPartitionGauges(MeterRegistry registry, Key key) {
        Gauge.builder("varde.feed.lag", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.lag() != null ? st.lag().doubleValue() : Double.NaN;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Unread entries behind the partition cursor (when source supports Lag)")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.paused", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.paused() ? 1.0 : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("1 when the feed partition is paused, 0 otherwise")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.failing", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.failing() ? 1.0 : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("1 while the partition's polls keep failing (e.g. a halted poison delivery), 0 otherwise")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.failures", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.failures() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Consecutive failed polls of the partition")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.items.rejected", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.itemsRejected() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Deliveries rejected (DEAD_LETTER poison policy or skipFailing)")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.items.ingested", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.itemsIngested() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Total accepted entries ingested by this feed partition")
            .strongReference(true)
            .register(registry);

        Gauge.builder("varde.feed.cursor.age.seconds", this, m -> m.cursorAgeSeconds(key))
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .baseUnit("seconds")
            .description("Seconds since the partition cursor last moved, by the database clock at the last refresh")
            .strongReference(true)
            .register(registry);
    }

    private @Nullable PartitionStatus status(Key key) {
        return binder.latest().partitions().get(key);
    }

    private double cursorAgeSeconds(Key key) {
        Snapshot snapshot = binder.latest();
        PartitionStatus st = snapshot.partitions().get(key);
        Instant movedAt = st != null ? st.lastMovedAt() : null;
        if (movedAt == null) {
            return 0.0;
        }
        long millis = Duration.between(movedAt, snapshot.takenAt()).toMillis();
        return millis <= 0 ? 0.0 : millis / 1000.0;
    }
}
