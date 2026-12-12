package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.feed.Feed;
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
 * <p>Partition gauges are registered as partitions are found: on each scrape of
 * {@code varde.feed.count} the cached snapshot is refreshed when stale, so a binder bound before
 * the feeds start (as under Spring Boot) still picks their partitions up once they run.
 */
public final class VardeFeedMetrics implements MeterBinder {

    private record Key(String feed, String partition) {}

    private record Snapshot(long fetchedNanos, Map<Key, PartitionStatus> statuses) {}

    private final VardeFeeds feeds;
    private final long refreshIntervalNanos;
    private final AtomicReference<Snapshot> cache = new AtomicReference<>(new Snapshot(0L, Map.of()));
    private final Set<Key> registered = ConcurrentHashMap.newKeySet();
    private volatile @Nullable MeterRegistry boundRegistry;

    public VardeFeedMetrics(VardeFeeds feeds) {
        this(feeds, Duration.ofSeconds(10));
    }

    public VardeFeedMetrics(VardeFeeds feeds, Duration refreshInterval) {
        this.feeds = Objects.requireNonNull(feeds, "feeds");
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        if (refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be >= 0");
        }
        this.refreshIntervalNanos = refreshInterval.toNanos();
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        this.boundRegistry = Objects.requireNonNull(registry, "registry");
        Gauge.builder("varde.feed.count", this, m -> {
                m.refreshIfStale();
                return m.feeds.feeds().size();
            })
            .description("Number of registered Varde feeds")
            .register(registry);
        refresh();
    }

    private void refreshIfStale() {
        Snapshot snap = cache.get();
        if (snap.fetchedNanos() == 0L || (System.nanoTime() - snap.fetchedNanos()) >= refreshIntervalNanos) {
            refresh();
        }
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered partitions. */
    public void refresh() {
        if (!feeds.isRunning()) {
            return;
        }
        Map<Key, PartitionStatus> map = new LinkedHashMap<>();
        for (Feed<?> feed : feeds.feeds()) {
            List<PartitionStatus> list = feeds.status(feed.name());
            for (PartitionStatus st : list) {
                Key key = new Key(st.feed(), st.partition());
                map.put(key, st);
                registerPartitionGauges(key);
            }
        }
        cache.set(new Snapshot(System.nanoTime(), Map.copyOf(map)));
    }

    private void registerPartitionGauges(Key key) {
        MeterRegistry registry = this.boundRegistry;
        if (registry == null || !registered.add(key)) {
            return;
        }
        Gauge.builder("varde.feed.lag", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.lag() != null ? st.lag().doubleValue() : Double.NaN;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Unread entries behind the partition cursor (when source supports Lag)")
            .register(registry);

        Gauge.builder("varde.feed.paused", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.paused() ? 1.0 : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("1 when the feed partition is paused, 0 otherwise")
            .register(registry);

        Gauge.builder("varde.feed.failing", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null && st.failing() ? 1.0 : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("1 while the partition's polls keep failing (e.g. a halted poison delivery), 0 otherwise")
            .register(registry);

        Gauge.builder("varde.feed.failures", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.failures() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Consecutive failed polls of the partition")
            .register(registry);

        Gauge.builder("varde.feed.items.rejected", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.itemsRejected() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Deliveries rejected (DEAD_LETTER poison policy or skipFailing)")
            .register(registry);

        Gauge.builder("varde.feed.items.ingested", this, m -> {
                PartitionStatus st = m.status(key);
                return st != null ? (double) st.itemsIngested() : 0.0;
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Total accepted entries ingested by this feed partition")
            .register(registry);

        Gauge.builder("varde.feed.cursor.age.seconds", this, m -> {
                PartitionStatus st = m.status(key);
                if (st == null || st.lastMovedAt() == null) {
                    return 0.0;
                }
                return Math.max(0.0, Duration.between(st.lastMovedAt(), Instant.now()).toMillis() / 1000.0);
            })
            .tag("feed", key.feed())
            .tag("partition", key.partition())
            .description("Seconds since the partition cursor last moved")
            .register(registry);
    }

    private @Nullable PartitionStatus status(Key key) {
        refreshIfStale();
        return cache.get().statuses().get(key);
    }
}
