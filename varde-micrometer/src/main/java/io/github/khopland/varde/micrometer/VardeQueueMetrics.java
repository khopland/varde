package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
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
 * <p>Refreshes on a dedicated daemon scheduler with a bounded query timeout and adaptive backoff
 * ({@code max(refreshInterval, lastDuration * backoffFactor)}, clamped to {@code maxRefreshInterval}) so
 * slow catalog or queue queries never stall Micrometer scrape threads such as {@code /actuator/prometheus}.
 * Gauge callbacks only read the latest in-memory snapshot:
 * <ul>
 *   <li>{@value #TOPICS}: number of topics observed in the latest snapshot</li>
 *   <li>{@value #TASKS}: tasks per {@code topic} and {@code state} ({@code ready}, {@code active},
 *       {@code scheduled}, {@code suspended}, {@code dead_letter})</li>
 *   <li>{@value #FAILING}: tasks currently failing or dead-lettered per {@code topic}</li>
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
    public static final Duration DEFAULT_QUERY_TIMEOUT = Duration.ofSeconds(5);
    public static final double DEFAULT_BACKOFF_FACTOR = 4.0;
    public static final Duration DEFAULT_MAX_REFRESH_INTERVAL = Duration.ofMinutes(5);

    private static final long STARTUP_POLL_NANOS = Duration.ofMillis(250).toNanos();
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
    private final Duration queryTimeout;
    private final double backoffFactor;
    private final long maxRefreshNanos;
    private final LongSupplier nanoClock;

    private final Object refreshLock = new Object();
    private final Object lifecycleLock = new Object();
    private final List<RegistryBinding> bindings = new CopyOnWriteArrayList<>();

    private volatile Map<String, VardeAdmin.IndexStats> latestIndexes = Map.of();
    private volatile Map<String, VardeAdmin.TopicQueueSnapshot> latest = Map.of();
    private volatile boolean refreshedOnce;
    private volatile long lastRefreshDurationNanos;
    private volatile long nextDelayNanos;
    private int consecutiveFailures;

    private @Nullable ScheduledExecutorService scheduler;
    private @Nullable ScheduledFuture<?> scheduled;
    private volatile boolean closed;

    public VardeQueueMetrics(Varde varde, Duration refreshInterval) {
        this(
            varde,
            refreshInterval,
            DEFAULT_QUERY_TIMEOUT,
            DEFAULT_BACKOFF_FACTOR,
            maxDuration(DEFAULT_MAX_REFRESH_INTERVAL, Objects.requireNonNull(refreshInterval, "refreshInterval"))
        );
    }

    private VardeQueueMetrics(
        Varde varde,
        Duration refreshInterval,
        Duration queryTimeout,
        double backoffFactor,
        Duration maxRefreshInterval
    ) {
        this(varde, refreshInterval, queryTimeout, backoffFactor, maxRefreshInterval, System::nanoTime);
    }

    VardeQueueMetrics(
        Varde varde,
        Duration refreshInterval,
        Duration queryTimeout,
        double backoffFactor,
        Duration maxRefreshInterval,
        LongSupplier nanoClock
    ) {
        this.varde = Objects.requireNonNull(varde, "varde");
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        Objects.requireNonNull(queryTimeout, "queryTimeout");
        Objects.requireNonNull(maxRefreshInterval, "maxRefreshInterval");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        if (refreshInterval.isZero() || refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be > 0");
        }
        if (queryTimeout.isNegative()) {
            throw new IllegalArgumentException("queryTimeout must be >= 0");
        }
        if (!Double.isFinite(backoffFactor) || backoffFactor < 1.0) {
            throw new IllegalArgumentException("backoffFactor must be finite and >= 1.0");
        }
        if (maxRefreshInterval.compareTo(refreshInterval) < 0) {
            throw new IllegalArgumentException("maxRefreshInterval must be >= refreshInterval");
        }
        this.refreshNanos = refreshInterval.toNanos();
        this.queryTimeout = queryTimeout;
        this.backoffFactor = backoffFactor;
        this.maxRefreshNanos = maxRefreshInterval.toNanos();
        this.nextDelayNanos = this.refreshNanos;
    }

    /** Creates a builder with configurable query timeout and adaptive backoff. */
    public static Builder builder(Varde varde) {
        return new Builder(varde);
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        RegistryBinding binding = findOrAddBinding(registry);
        if (binding == null) {
            return;
        }
        Gauge.builder(TOPICS, this, self -> (double) self.latest.size())
            .strongReference(true)
            .register(registry);
        registerKnownGauges(binding);
        if (!refreshedOnce && varde.isRunning()) {
            refreshNow();
        }
        ensureSchedulerStarted();
    }

    /** Forces an immediate refresh of the cached snapshot. */
    public void refreshNow() {
        if (!varde.isRunning()) {
            return;
        }
        synchronized (refreshLock) {
            if (!varde.isRunning()) {
                return;
            }
            long startedNanos = nanoClock.getAsLong();
            boolean failed = false;
            try {
                VardeAdmin admin = adminForRefresh();
                List<VardeAdmin.TopicQueueSnapshot> snapshots = admin.queueSnapshots();
                Map<String, VardeAdmin.TopicQueueSnapshot> byTopic = new HashMap<>(snapshots.size() * 2);
                for (VardeAdmin.TopicQueueSnapshot s : snapshots) {
                    byTopic.put(s.topic(), s);
                }
                latest = Map.copyOf(byTopic);
                refreshedOnce = true;
                refreshIndexes(admin);
                for (RegistryBinding binding : bindings) {
                    registerKnownGauges(binding);
                }
            } catch (RuntimeException e) {
                failed = true;
                refreshedOnce = true;
                log.debug("Failed to refresh Varde queue gauges: {}", e.getMessage());
            } finally {
                long durationNanos = Math.max(0L, nanoClock.getAsLong() - startedNanos);
                lastRefreshDurationNanos = durationNanos;
                nextDelayNanos = computeNextDelayNanos(durationNanos, failed);
            }
        }
    }

    /** Duration of the most recent refresh attempt (zero before the first refresh). */
    public Duration lastRefreshDuration() {
        return Duration.ofNanos(lastRefreshDurationNanos);
    }

    /** Adaptive delay scheduled before the next background refresh. */
    public Duration nextRefreshDelay() {
        return Duration.ofNanos(nextDelayNanos);
    }

    @Override
    public void close() {
        ScheduledExecutorService exec;
        synchronized (lifecycleLock) {
            if (closed) {
                return;
            }
            closed = true;
            ScheduledFuture<?> current = scheduled;
            if (current != null) {
                current.cancel(true);
                scheduled = null;
            }
            exec = scheduler;
            scheduler = null;
        }
        if (exec != null) {
            exec.shutdownNow();
        }
    }

    private @Nullable RegistryBinding findOrAddBinding(MeterRegistry registry) {
        synchronized (lifecycleLock) {
            for (RegistryBinding existing : bindings) {
                if (Objects.equals(existing.registry, registry)) {
                    return null;
                }
            }
            RegistryBinding binding = new RegistryBinding(registry);
            bindings.add(binding);
            return binding;
        }
    }

    private void ensureSchedulerStarted() {
        synchronized (lifecycleLock) {
            if (closed || scheduler != null) {
                return;
            }
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "varde-queue-metrics");
                t.setDaemon(true);
                return t;
            });
            scheduler = exec;
            long initialDelay = refreshedOnce ? nextDelayNanos : Math.min(refreshNanos, STARTUP_POLL_NANOS);
            scheduled = exec.schedule(this::backgroundTick, initialDelay, TimeUnit.NANOSECONDS);
        }
    }

    private void backgroundTick() {
        if (closed) {
            return;
        }
        long delayNanos;
        try {
            if (varde.isRunning()) {
                refreshNow();
                delayNanos = nextDelayNanos;
            } else {
                delayNanos = refreshedOnce ? refreshNanos : Math.min(refreshNanos, STARTUP_POLL_NANOS);
            }
        } catch (Throwable t) {
            log.debug("Unexpected error in Varde queue metrics scheduler: {}", t.getMessage());
            delayNanos = computeNextDelayNanos(0L, true);
            nextDelayNanos = delayNanos;
        }
        synchronized (lifecycleLock) {
            if (!closed && scheduler != null) {
                scheduled = scheduler.schedule(this::backgroundTick, delayNanos, TimeUnit.NANOSECONDS);
            }
        }
    }

    private long computeNextDelayNanos(long durationNanos, boolean failed) {
        long adaptiveNanos = multiplyClamp(durationNanos, backoffFactor);
        long baseNanos;
        if (failed) {
            int failures = ++consecutiveFailures;
            baseNanos = shiftClamp(refreshNanos, Math.min(failures - 1, 20));
        } else {
            consecutiveFailures = 0;
            baseNanos = refreshNanos;
        }
        long target = Math.max(baseNanos, adaptiveNanos);
        return Math.min(maxRefreshNanos, Math.max(refreshNanos, target));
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

    private void refreshIndexes(VardeAdmin admin) {
        try {
            Map<String, VardeAdmin.IndexStats> byName = new HashMap<>();
            for (VardeAdmin.IndexStats i : admin.indexStats()) {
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

    private void registerKnownGauges(RegistryBinding binding) {
        for (String topic : latest.keySet()) {
            registerTopicGauges(binding, topic);
        }
        for (String index : latestIndexes.keySet()) {
            registerIndexGauges(binding, index);
        }
    }

    private void registerIndexGauges(RegistryBinding binding, String index) {
        if (!binding.registeredIndexes.add(index)) {
            return;
        }
        Gauge.builder(INDEX_SIZE_BYTES, this, self -> indexValue(self, index, i -> (double) i.sizeBytes()))
            .tag("index", index)
            .baseUnit("bytes")
            .strongReference(true)
            .register(binding.registry);
        Gauge.builder(INDEX_BLOAT_RATIO, this, self -> indexValue(self, index, VardeAdmin.IndexStats::estimatedBloat))
            .tag("index", index)
            .strongReference(true)
            .register(binding.registry);
    }

    private static double indexValue(
        VardeQueueMetrics self,
        String index,
        ToDoubleFunction<VardeAdmin.IndexStats> extractor
    ) {
        VardeAdmin.IndexStats stats = self.latestIndexes.get(index);
        return stats != null ? extractor.applyAsDouble(stats) : 0.0;
    }

    private void registerTopicGauges(RegistryBinding binding, String topic) {
        if (!binding.registeredTopics.add(topic)) {
            return;
        }
        for (Map.Entry<String, ToDoubleFunction<VardeAdmin.TopicQueueSnapshot>> state : STATES.entrySet()) {
            ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor = state.getValue();
            Gauge.builder(TASKS, this, self -> value(self, topic, extractor))
                .tag("topic", topic)
                .tag("state", state.getKey())
                .strongReference(true)
                .register(binding.registry);
        }
        Gauge.builder(FAILING, this, self -> value(self, topic, s -> (double) s.failing()))
            .tag("topic", topic)
            .strongReference(true)
            .register(binding.registry);
        Gauge.builder(OLDEST_READY_SECONDS, this, self -> value(self, topic, s -> ageSeconds(s.oldestReadyAt(), s.takenAt())))
            .tag("topic", topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(binding.registry);
        Gauge.builder(OLDEST_FAILING_SECONDS, this, self -> value(self, topic, s -> ageSeconds(s.oldestFailingAt(), s.takenAt())))
            .tag("topic", topic)
            .baseUnit("seconds")
            .strongReference(true)
            .register(binding.registry);
    }

    private static double value(
        VardeQueueMetrics self,
        String topic,
        ToDoubleFunction<VardeAdmin.TopicQueueSnapshot> extractor
    ) {
        VardeAdmin.TopicQueueSnapshot snapshot = self.latest.get(topic);
        return snapshot != null ? extractor.applyAsDouble(snapshot) : 0.0;
    }

    private static double ageSeconds(@Nullable Instant oldest, Instant takenAt) {
        if (oldest == null) {
            return 0.0;
        }
        long millis = Duration.between(oldest, takenAt).toMillis();
        return millis <= 0 ? 0.0 : millis / 1000.0;
    }

    private static long multiplyClamp(long value, double factor) {
        double scaled = value * factor;
        if (!Double.isFinite(scaled) || scaled >= Long.MAX_VALUE) {
            return Long.MAX_VALUE;
        }
        return Math.max(0L, (long) scaled);
    }

    private static long shiftClamp(long value, int shift) {
        if (shift <= 0) {
            return value;
        }
        if (shift >= 62 || value > (Long.MAX_VALUE >> shift)) {
            return Long.MAX_VALUE;
        }
        return value << shift;
    }

    private static Duration maxDuration(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private static final class RegistryBinding {
        final MeterRegistry registry;
        final Set<String> registeredTopics = ConcurrentHashMap.newKeySet();
        final Set<String> registeredIndexes = ConcurrentHashMap.newKeySet();

        RegistryBinding(MeterRegistry registry) {
            this.registry = registry;
        }
    }

    /** Builder for {@link VardeQueueMetrics}. */
    public static final class Builder {
        private final Varde varde;
        private Duration refreshInterval = DEFAULT_REFRESH_INTERVAL;
        private Duration queryTimeout = DEFAULT_QUERY_TIMEOUT;
        private double backoffFactor = DEFAULT_BACKOFF_FACTOR;
        private @Nullable Duration maxRefreshInterval;

        private Builder(Varde varde) {
            this.varde = Objects.requireNonNull(varde, "varde");
        }

        /** Base interval between background refreshes (default 10 s). */
        public Builder refreshInterval(Duration refreshInterval) {
            this.refreshInterval = Objects.requireNonNull(refreshInterval, "refreshInterval");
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

        public VardeQueueMetrics build() {
            Duration maxInterval = maxRefreshInterval != null
                ? maxRefreshInterval
                : maxDuration(DEFAULT_MAX_REFRESH_INTERVAL, refreshInterval);
            return new VardeQueueMetrics(varde, refreshInterval, queryTimeout, backoffFactor, maxInterval);
        }
    }
}
