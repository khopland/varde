package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToDoubleFunction;
import java.util.regex.Pattern;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cached per-topic queue depth and SLA age gauges backed by {@link VardeAdmin#queueSnapshots()}.
 *
 * <p>Refreshes at most once per {@code refreshInterval} (default 10 s) so frequent metrics scrapes
 * never overload {@code varde.run_queue}:
 * <ul>
 *   <li>{@value #TOPICS}: number of topics observed in the latest snapshot</li>
 *   <li>{@value #TASKS}: tasks per {@code topic} and {@code state} ({@code ready}, {@code active},
 *       {@code scheduled}, {@code dead_letter})</li>
 *   <li>{@value #FAILING}: tasks currently failing or dead-lettered per {@code topic}</li>
 *   <li>{@value #OLDEST_READY_SECONDS}: age in seconds of the oldest ready task (0 when none)</li>
 *   <li>{@value #OLDEST_FAILING_SECONDS}: age in seconds since the oldest failing task first failed (0 when none)</li>
 *   <li>{@value #INDEX_SIZE_BYTES}: size of each {@code run_queue} index, tagged {@code index}</li>
 *   <li>{@value #INDEX_BLOAT_RATIO}: estimated dead-space fraction (0..1) of each {@code run_queue} index</li>
 * </ul>
 */
public final class VardeQueueMetrics implements MeterBinder {

    public static final String TOPICS = "varde.queue.topics";
    public static final String TASKS = "varde.queue.tasks";
    public static final String FAILING = "varde.queue.failing";
    public static final String OLDEST_READY_SECONDS = "varde.queue.oldest.ready.seconds";
    public static final String OLDEST_FAILING_SECONDS = "varde.queue.oldest.failing.seconds";
    public static final String INDEX_SIZE_BYTES = "varde.index.size.bytes";
    public static final String INDEX_BLOAT_RATIO = "varde.index.bloat.ratio";

    private static final Logger log = LoggerFactory.getLogger(VardeQueueMetrics.class);
    /** Transient index names created by PostgreSQL during {@code REINDEX INDEX CONCURRENTLY}. */
    private static final Pattern TRANSIENT_REINDEX_SUFFIX = Pattern.compile("_cc(?:new|old)\\d*$");
    private static final Map<String, ToDoubleFunction<VardeAdmin.TopicQueueSnapshot>> STATES = Map.of(
        "ready", s -> (double) s.ready(),
        "active", s -> (double) s.active(),
        "scheduled", s -> (double) s.scheduled(),
        "suspended", s -> (double) s.suspended(),
        "dead_letter", s -> (double) s.deadLetter()
    );

    private final Varde varde;
    private final long refreshNanos;
    private final Set<String> registeredTopics = ConcurrentHashMap.newKeySet();
    private final Set<String> registeredIndexes = ConcurrentHashMap.newKeySet();
    private volatile Map<String, VardeAdmin.IndexStats> latestIndexes = Map.of();
    private volatile Map<String, VardeAdmin.TopicQueueSnapshot> latest = Map.of();
    private volatile long lastRefreshNanos;
    private volatile boolean refreshedOnce;
    private volatile @Nullable MeterRegistry boundRegistry;

    public VardeQueueMetrics(Varde varde, Duration refreshInterval) {
        this.varde = Objects.requireNonNull(varde, "varde");
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        if (refreshInterval.isZero() || refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be > 0");
        }
        this.refreshNanos = refreshInterval.toNanos();
    }

    @Override
    public synchronized void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        if (Objects.equals(this.boundRegistry, registry)) {
            return;
        }
        this.boundRegistry = registry;
        registeredTopics.clear();
        registeredIndexes.clear();
        Gauge.builder(TOPICS, this, self -> (double) self.refreshIfStale().size())
            .strongReference(true)
            .register(registry);
        refreshIfStale();
    }

    /** Forces an immediate refresh of the cached snapshot (primarily useful in tests). */
    public void refreshNow() {
        refreshedOnce = false;
        refreshIfStale();
    }

    private Map<String, VardeAdmin.TopicQueueSnapshot> refreshIfStale() {
        if (!varde.isRunning()) {
            return latest;
        }
        long now = System.nanoTime();
        if (refreshedOnce && (now - lastRefreshNanos) < refreshNanos) {
            return latest;
        }
        synchronized (this) {
            now = System.nanoTime();
            if (refreshedOnce && (now - lastRefreshNanos) < refreshNanos) {
                return latest;
            }
            try {
                List<VardeAdmin.TopicQueueSnapshot> snapshots = varde.admin().queueSnapshots();
                Map<String, VardeAdmin.TopicQueueSnapshot> byTopic = new HashMap<>(snapshots.size() * 2);
                for (VardeAdmin.TopicQueueSnapshot s : snapshots) {
                    byTopic.put(s.topic(), s);
                }
                latest = Map.copyOf(byTopic);
                lastRefreshNanos = System.nanoTime();
                refreshedOnce = true;
                refreshIndexes();
                MeterRegistry reg = boundRegistry;
                if (reg != null) {
                    for (String topic : byTopic.keySet()) {
                        registerTopicGauges(reg, topic);
                    }
                    for (String index : latestIndexes.keySet()) {
                        registerIndexGauges(reg, index);
                    }
                }
            } catch (RuntimeException e) {
                lastRefreshNanos = System.nanoTime();
                refreshedOnce = true;
                log.debug("Failed to refresh Varde queue gauges: {}", e.getMessage());
            }
            return latest;
        }
    }

    private void refreshIndexes() {
        try {
            Map<String, VardeAdmin.IndexStats> byName = new HashMap<>();
            for (VardeAdmin.IndexStats i : varde.admin().indexStats()) {
                if (TRANSIENT_REINDEX_SUFFIX.matcher(i.name()).find()) {
                    continue;
                }
                byName.put(i.name(), i);
            }
            latestIndexes = Map.copyOf(byName);
        } catch (RuntimeException e) {
            log.debug("Failed to refresh Varde index gauges: {}", e.getMessage());
        }
    }

    private void registerIndexGauges(MeterRegistry registry, String index) {
        if (!registeredIndexes.add(index)) {
            return;
        }
        Gauge.builder(INDEX_SIZE_BYTES, this, self -> indexValue(self, index, i -> (double) i.sizeBytes()))
            .tag("index", index)
            .baseUnit("bytes")
            .strongReference(true)
            .register(registry);
        Gauge.builder(INDEX_BLOAT_RATIO, this, self -> indexValue(self, index, VardeAdmin.IndexStats::estimatedBloat))
            .tag("index", index)
            .strongReference(true)
            .register(registry);
    }

    private static double indexValue(
        VardeQueueMetrics self,
        String index,
        ToDoubleFunction<VardeAdmin.IndexStats> extractor
    ) {
        self.refreshIfStale();
        VardeAdmin.IndexStats stats = self.latestIndexes.get(index);
        return stats != null ? extractor.applyAsDouble(stats) : 0.0;
    }

    private void registerTopicGauges(MeterRegistry registry, String topic) {
        if (!registeredTopics.add(topic)) {
            return;
        }
        for (Map.Entry<String, ToDoubleFunction<VardeAdmin.TopicQueueSnapshot>> state : STATES.entrySet()) {
            ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor = state.getValue();
            Gauge.builder(TASKS, this, self -> value(self, topic, extractor))
                .tag("topic", topic)
                .tag("state", state.getKey())
                .strongReference(true)
                .register(registry);
        }
        Gauge.builder(FAILING, this, self -> value(self, topic, s -> (double) s.failing()))
            .tag("topic", topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(OLDEST_READY_SECONDS, this, self -> value(self, topic, s -> ageSeconds(s.oldestReadyAt(), s.takenAt())))
            .tag("topic", topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(registry);
        Gauge.builder(OLDEST_FAILING_SECONDS, this, self -> value(self, topic, s -> ageSeconds(s.oldestFailingAt(), s.takenAt())))
            .tag("topic", topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(registry);
    }

    private static double value(
        VardeQueueMetrics self,
        String topic,
        ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor
    ) {
        VardeAdmin.TopicQueueSnapshot snapshot = self.refreshIfStale().get(topic);
        return snapshot != null ? extractor.applyAsDouble(snapshot) : 0.0;
    }

    private static double ageSeconds(@Nullable Instant oldest, Instant takenAt) {
        if (oldest == null) {
            return 0.0;
        }
        long millis = Duration.between(oldest, takenAt).toMillis();
        return millis <= 0 ? 0.0 : millis / 1000.0;
    }
}
