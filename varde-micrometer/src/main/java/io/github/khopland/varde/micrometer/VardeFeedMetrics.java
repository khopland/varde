package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.feed.Feed;
import io.github.khopland.varde.feed.PartitionStatus;
import io.github.khopland.varde.feed.VardeFeeds;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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

    private static final Logger log = LoggerFactory.getLogger(VardeFeedMetrics.class);

    private record Key(String feed, String partition) {}

    private record Snapshot(boolean initialized, long fetchedNanos, Map<Key, PartitionStatus> statuses) {}

    private final VardeFeeds feeds;
    private final long refreshIntervalNanos;
    private final Object refreshLock = new Object();
    private final AtomicReference<Snapshot> cache = new AtomicReference<>(new Snapshot(false, 0L, Map.of()));
    private final List<MeterRegistry> registries = new CopyOnWriteArrayList<>();
    private final Map<MeterRegistry, Set<Key>> registeredByRegistry = new ConcurrentHashMap<>();
    private final Set<Key> knownKeys = ConcurrentHashMap.newKeySet();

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
        Objects.requireNonNull(registry, "registry");
        synchronized (refreshLock) {
            if (registeredByRegistry.putIfAbsent(registry, ConcurrentHashMap.newKeySet()) != null) {
                return;
            }
            registries.add(registry);
            Gauge.builder("varde.feed.count", this, m -> {
                    m.refreshIfStale();
                    return m.feeds.feeds().size();
                })
                .description("Number of registered Varde feeds")
                .strongReference(true)
                .register(registry);
            for (Key key : knownKeys) {
                registerPartitionGauges(registry, key);
            }
            refreshLocked();
        }
    }

    private void refreshIfStale() {
        if (!feeds.isRunning()) {
            return;
        }
        Snapshot snap = cache.get();
        if (snap.initialized() && (System.nanoTime() - snap.fetchedNanos()) < refreshIntervalNanos) {
            return;
        }
        synchronized (refreshLock) {
            snap = cache.get();
            if (snap.initialized() && (System.nanoTime() - snap.fetchedNanos()) < refreshIntervalNanos) {
                return;
            }
            refreshLocked();
        }
    }

    /** Forces a snapshot refresh and registers gauges for any newly discovered partitions. */
    public void refresh() {
        synchronized (refreshLock) {
            refreshLocked();
        }
    }

    private void refreshLocked() {
        if (!feeds.isRunning()) {
            return;
        }
        try {
            Map<Key, PartitionStatus> map = new LinkedHashMap<>();
            for (Feed<?> feed : feeds.feeds()) {
                List<PartitionStatus> list = feeds.status(feed.name());
                for (PartitionStatus st : list) {
                    Key key = new Key(st.feed(), st.partition());
                    map.put(key, st);
                    knownKeys.add(key);
                    registerPartitionGaugesAcrossRegistries(key);
                }
            }
            cache.set(new Snapshot(true, System.nanoTime(), Map.copyOf(map)));
        } catch (RuntimeException e) {
            Snapshot prev = cache.get();
            cache.set(new Snapshot(true, System.nanoTime(), prev.statuses()));
            log.debug("Failed to refresh Varde feed gauges: {}", e.getMessage());
        }
    }

    private void registerPartitionGaugesAcrossRegistries(Key key) {
        for (MeterRegistry registry : registries) {
            registerPartitionGauges(registry, key);
        }
    }

    private void registerPartitionGauges(MeterRegistry registry, Key key) {
        Set<Key> regKeys = registeredByRegistry.get(registry);
        if (regKeys == null || !regKeys.add(key)) {
            return;
        }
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
            .strongReference(true)
            .register(registry);
    }

    private @Nullable PartitionStatus status(Key key) {
        refreshIfStale();
        return cache.get().statuses().get(key);
    }
}
