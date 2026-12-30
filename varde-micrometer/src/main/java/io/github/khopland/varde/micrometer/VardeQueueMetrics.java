package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.ToDoubleFunction;
import java.util.regex.Pattern;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.engine.VardeEngine;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cached per-topic queue depth and SLA age gauges backed by {@link io.github.khopland.varde.ClusterAdmin#queueSnapshots()}.
 *
 * <p>Refreshes on a dedicated daemon scheduler with a bounded query timeout and adaptive backoff
 * ({@code max(refreshInterval, lastDuration * backoffFactor)}, clamped to {@code maxRefreshInterval}) so
 * slow catalog or queue queries never stall Micrometer scrape threads such as {@code /actuator/prometheus}.
 * Gauge callbacks only read the latest in-memory snapshot:
 * <ul>
 *   <li>{@value #TOPICS}: number of topics observed in the latest snapshot</li>
 *   <li>{@value #TASKS}: tasks per {@code topic} and {@code state} ({@code ready}, {@code active},
 *       {@code scheduled}, {@code suspended}, {@code dead_letter})</li>
 *   <li>{@value #FAILING}: tasks in the queue that have failed, per {@code topic}, without dead letters</li>
 *   <li>{@value #OLDEST_READY_SECONDS}: age in seconds of the oldest ready task (0 when none)</li>
 *   <li>{@value #OLDEST_FAILING_SECONDS}: age in seconds since the oldest failing task first failed (0 when none)</li>
 *   <li>{@value #INDEX_SIZE_BYTES}: size of each {@code run_queue} index, tagged {@code index}</li>
 *   <li>{@value #INDEX_BLOAT_RATIO}: estimated dead-space fraction (0..1) of each {@code run_queue} index</li>
 * </ul>
 */
public final class VardeQueueMetrics implements MeterBinder, AutoCloseable {

    public static final String TOPICS = "varde.queue.topics";
    public static final String TASKS = "varde.queue.tasks";
    public static final String FAILING = "varde.queue.failing";
    public static final String OLDEST_READY_SECONDS = "varde.queue.oldest.ready.seconds";
    public static final String OLDEST_FAILING_SECONDS = "varde.queue.oldest.failing.seconds";
    public static final String INDEX_SIZE_BYTES = "varde.index.size.bytes";
    public static final String INDEX_BLOAT_RATIO = "varde.index.bloat.ratio";

    public static final Duration DEFAULT_REFRESH_INTERVAL = Duration.ofSeconds(10);
    public static final Duration DEFAULT_INDEX_REFRESH_INTERVAL = Duration.ofMinutes(5);
    public static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(5);
    public static final double DEFAULT_BACKOFF_FACTOR = 4.0;
    public static final Duration DEFAULT_MAX_REFRESH_INTERVAL = Duration.ofMinutes(5);

    private static final Snapshot EMPTY = new Snapshot(Map.of(), Map.of(), 0.0);
    /** Of a node that leaves it to another to say how the queue is doing. A 0 would say that it is empty. */
    private static final Snapshot SILENT = new Snapshot(Map.of(), Map.of(), Double.NaN);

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

    /** A topic or an index, each with its own set of gauges. */
    private sealed interface Key {}

    private record TopicKey(String topic) implements Key {}

    private record IndexKey(String index) implements Key {}

    /** @param absent what the gauge of something says that is not in here */
    private record Snapshot(
        Map<String, VardeAdmin.TopicQueueSnapshot> topics,
        Map<String, VardeAdmin.IndexStats> indexes,
        double absent
    ) {}

    private final Varde varde;
    private final Duration queryTimeout;
    private final long indexRefreshNanos;
    private final boolean leaderOnly;
    private final LongSupplier nanoClock;
    private final BackgroundGaugeBinder<Key, Snapshot> binder;
    private boolean indexesLoaded;
    private long lastIndexRefreshNanos;

    public VardeQueueMetrics(Varde varde, Duration refreshInterval) {
        this(
            varde,
            refreshInterval,
            DEFAULT_INDEX_REFRESH_INTERVAL,
            DEFAULT_QUERY_TIMEOUT,
            DEFAULT_BACKOFF_FACTOR,
            BackgroundGaugeBinder.maxDuration(
                DEFAULT_MAX_REFRESH_INTERVAL, Objects.requireNonNull(refreshInterval, "refreshInterval")),
            false,
            System::nanoTime
        );
    }

    VardeQueueMetrics(
        Varde varde,
        Duration refreshInterval,
        Duration queryTimeout,
        double backoffFactor,
        Duration maxRefreshInterval,
        LongSupplier nanoClock
    ) {
        this(varde, refreshInterval, DEFAULT_INDEX_REFRESH_INTERVAL, queryTimeout, backoffFactor, maxRefreshInterval, false, nanoClock);
    }

    VardeQueueMetrics(
        Varde varde,
        Duration refreshInterval,
        Duration indexRefreshInterval,
        Duration queryTimeout,
        double backoffFactor,
        Duration maxRefreshInterval,
        boolean leaderOnly,
        LongSupplier nanoClock
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
        Objects.requireNonNull(indexRefreshInterval, "indexRefreshInterval");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        if (queryTimeout.isNegative()) {
            throw new IllegalArgumentException("queryTimeout must be >= 0");
        }
        if (indexRefreshInterval.isNegative()) {
            throw new IllegalArgumentException("indexRefreshInterval must be >= 0");
        }
        this.indexRefreshNanos = indexRefreshInterval.toNanos();
        this.leaderOnly = leaderOnly;
        this.binder = new BackgroundGaugeBinder<>(
            "queue",
            new QueueSource(),
            EMPTY,
            refreshInterval,
            backoffFactor,
            maxRefreshInterval,
            nanoClock
        );
    }

    /** Creates a builder with configurable query timeout and adaptive backoff. */
    public static Builder builder(Varde varde) {
        return new Builder(varde);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        binder.bindTo(registry);
    }

    /** Forces an immediate refresh of the cached snapshot. */
    public void refreshNow() {
        binder.refreshNow();
    }

    /** Duration of the most recent refresh attempt (zero before the first refresh). */
    public Duration lastRefreshDuration() {
        return binder.lastRefreshDuration();
    }

    /** Adaptive delay scheduled before the next background refresh. */
    public Duration nextRefreshDelay() {
        return binder.nextRefreshDelay();
    }

    @Override
    public void close() {
        binder.close();
    }

    private final class QueueSource implements BackgroundGaugeBinder.Source<Key, Snapshot> {

        @Override
        public @Nullable Snapshot load(Snapshot previous) {
            if (!varde.isRunning()) {
                return null;
            }
            if (leaderOnly && varde instanceof VardeEngine engine && !engine.speaksForCluster()) {
                indexesLoaded = false;
                return SILENT;
            }
            VardeAdmin admin = adminForRefresh();
            List<VardeAdmin.TopicQueueSnapshot> snapshots = admin.cluster().queueSnapshots();
            Map<String, VardeAdmin.TopicQueueSnapshot> byTopic = new HashMap<>(snapshots.size() * 2);
            for (VardeAdmin.TopicQueueSnapshot s : snapshots) {
                byTopic.put(s.topic(), s);
            }
            return new Snapshot(Map.copyOf(byTopic), loadIndexesIfDue(admin, previous.indexes()), 0.0);
        }

        @Override
        public Collection<Key> keys(Snapshot snapshot) {
            List<Key> keys = new ArrayList<>(snapshot.topics().size() + snapshot.indexes().size());
            for (String topic : snapshot.topics().keySet()) {
                keys.add(new TopicKey(topic));
            }
            for (String index : snapshot.indexes().keySet()) {
                keys.add(new IndexKey(index));
            }
            return keys;
        }

        @Override
        public void registerFixedGauges(MeterRegistry registry) {
            Gauge.builder(TOPICS, binder, b -> b.latest().topics().size() + b.latest().absent())
                .strongReference(true)
                .register(registry);
        }

        @Override
        public void registerGauges(MeterRegistry registry, Key key) {
            switch (key) {
                case TopicKey(String topic) -> registerTopicGauges(registry, topic);
                case IndexKey(String index) -> registerIndexGauges(registry, index);
            }
        }
    }

    private VardeAdmin adminForRefresh() {
        VardeAdmin admin = varde.admin();
        if (queryTimeout.isZero()) {
            return admin;
        }
        try {
            VardeAdmin timed = admin.withQueryTimeout(queryTimeout);
            return timed != null ? timed : admin;
        } catch (UnsupportedOperationException e) {
            return admin;
        }
    }

    private Map<String, VardeAdmin.IndexStats> loadIndexesIfDue(
        VardeAdmin admin,
        Map<String, VardeAdmin.IndexStats> previous
    ) {
        if (indexRefreshNanos == 0L) {
            return Map.of();
        }
        long now = nanoClock.getAsLong();
        if (indexesLoaded && now - lastIndexRefreshNanos < indexRefreshNanos) {
            return previous;
        }
        try {
            Map<String, VardeAdmin.IndexStats> byName = new HashMap<>();
            for (VardeAdmin.IndexStats i : admin.cluster().indexStats()) {
                if (TRANSIENT_REINDEX_SUFFIX.matcher(i.name()).find()) {
                    continue;
                }
                byName.put(i.name(), i);
            }
            indexesLoaded = true;
            lastIndexRefreshNanos = now;
            return Map.copyOf(byName);
        } catch (RuntimeException e) {
            log.debug("Failed to refresh Varde index gauges: {}", e.getMessage());
            return previous;
        }
    }

    private void registerIndexGauges(MeterRegistry registry, String index) {
        Gauge.builder(INDEX_SIZE_BYTES, binder, b -> indexValue(b, index, i -> (double) i.sizeBytes()))
            .tag(ObserverSupport.TAG_INDEX, index)
            .baseUnit("bytes")
            .strongReference(true)
            .register(registry);
        Gauge.builder(INDEX_BLOAT_RATIO, binder, b -> indexValue(b, index, VardeAdmin.IndexStats::estimatedBloat))
            .tag(ObserverSupport.TAG_INDEX, index)
            .strongReference(true)
            .register(registry);
    }

    private static double indexValue(
        BackgroundGaugeBinder<Key, Snapshot> binder,
        String index,
        ToDoubleFunction<VardeAdmin.IndexStats> extractor
    ) {
        VardeAdmin.IndexStats stats = binder.latest().indexes().get(index);
        return stats != null ? extractor.applyAsDouble(stats) : binder.latest().absent();
    }

    private void registerTopicGauges(MeterRegistry registry, String topic) {
        for (Map.Entry<String, ToDoubleFunction<VardeAdmin.TopicQueueSnapshot>> state : STATES.entrySet()) {
            ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor = state.getValue();
            Gauge.builder(TASKS, binder, b -> value(b, topic, extractor))
                .tag(ObserverSupport.TAG_TOPIC, topic)
                .tag(ObserverSupport.TAG_STATE, state.getKey())
                .strongReference(true)
                .register(registry);
        }
        Gauge.builder(FAILING, binder, b -> value(b, topic, s -> (double) s.failing()))
            .tag(ObserverSupport.TAG_TOPIC, topic)
            .strongReference(true)
            .register(registry);
        Gauge.builder(OLDEST_READY_SECONDS, binder, b -> value(b, topic, s -> ageSeconds(s.oldestReadyAt(), s.takenAt())))
            .tag(ObserverSupport.TAG_TOPIC, topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(registry);
        Gauge.builder(OLDEST_FAILING_SECONDS, binder, b -> value(b, topic, s -> ageSeconds(s.oldestFailingAt(), s.takenAt())))
            .tag(ObserverSupport.TAG_TOPIC, topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(registry);
    }

    private static double value(
        BackgroundGaugeBinder<Key, Snapshot> binder,
        String topic,
        ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor
    ) {
        VardeAdmin.TopicQueueSnapshot snapshot = binder.latest().topics().get(topic);
        return snapshot != null ? extractor.applyAsDouble(snapshot) : binder.latest().absent();
    }

    private static double ageSeconds(@Nullable Instant oldest, Instant takenAt) {
        if (oldest == null) {
            return 0.0;
        }
        long millis = Duration.between(oldest, takenAt).toMillis();
        return millis <= 0 ? 0.0 : millis / 1000.0;
    }

    /** Builder for {@link VardeQueueMetrics}. */
    public static final class Builder {
        private final Varde varde;
        private Duration refreshInterval = DEFAULT_REFRESH_INTERVAL;
        private Duration indexRefreshInterval = DEFAULT_INDEX_REFRESH_INTERVAL;
        private Duration queryTimeout = DEFAULT_QUERY_TIMEOUT;
        private double backoffFactor = DEFAULT_BACKOFF_FACTOR;
        private @Nullable Duration maxRefreshInterval;
        private boolean leaderOnly;

        private Builder(Varde varde) {
            this.varde = Objects.requireNonNull(varde, "varde");
        }

        /** Base interval between background refreshes (default 10 s). */
        public Builder refreshInterval(Duration refreshInterval) {
            this.refreshInterval = Objects.requireNonNull(refreshInterval, "refreshInterval");
            return this;
        }

        /**
         * Minimum interval between index size/bloat catalog queries (default 5 m; {@link Duration#ZERO} disables
         * index gauges). Index stats are still loaded on the first refresh when enabled.
         */
        public Builder indexRefreshInterval(Duration indexRefreshInterval) {
            this.indexRefreshInterval = Objects.requireNonNull(indexRefreshInterval, "indexRefreshInterval");
            return this;
        }

        /** Per-query timeout applied via {@link VardeAdmin#withQueryTimeout(Duration)} (default 5 s; {@link Duration#ZERO} disables). */
        public Builder queryTimeout(Duration queryTimeout) {
            this.queryTimeout = Objects.requireNonNull(queryTimeout, "queryTimeout");
            return this;
        }

        /** Adaptive multiplier applied to the last refresh duration: {@code max(refreshInterval, lastDuration * factor)} (default 4.0). */
        public Builder backoffFactor(double backoffFactor) {
            this.backoffFactor = backoffFactor;
            return this;
        }

        /** Upper bound for adaptive and failure backoff delays (default 5 m). */
        public Builder maxRefreshInterval(Duration maxRefreshInterval) {
            this.maxRefreshInterval = Objects.requireNonNull(maxRefreshInterval, "maxRefreshInterval");
            return this;
        }

        /**
         * Whether one node of the cluster asks the database and the gauges of the others are {@code NaN} (default false). Use
         * {@code max}, which passes over those, to sum up the nodes. If no node runs tasks, all producer-only nodes ask.
         */
        public Builder leaderOnly(boolean leaderOnly) {
            this.leaderOnly = leaderOnly;
            return this;
        }

        public VardeQueueMetrics build() {
            Duration maxInterval = maxRefreshInterval != null
                ? maxRefreshInterval
                : BackgroundGaugeBinder.maxDuration(DEFAULT_MAX_REFRESH_INTERVAL, refreshInterval);
            return new VardeQueueMetrics(
                varde, refreshInterval, indexRefreshInterval, queryTimeout, backoffFactor, maxInterval, leaderOnly, System::nanoTime);
        }
    }
}
