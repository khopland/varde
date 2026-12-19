package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import io.micrometer.core.instrument.MeterRegistry;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps a snapshot read from Postgres fresh on a daemon thread, so gauge callbacks only read memory and a slow query
 * never stalls a Micrometer scrape thread such as {@code /actuator/prometheus}.
 *
 * <p>The delay before the next refresh is {@code max(refreshInterval, lastDuration * backoffFactor)}, doubled per
 * consecutive failure, and clamped to {@code maxRefreshInterval}. Gauges for each key are registered once per registry,
 * as keys first appear in a snapshot.
 *
 * @param <K> what one set of gauges is registered for, such as a topic
 * @param <S> the snapshot the gauges read
 */
final class BackgroundGaugeBinder<K, S> implements AutoCloseable {

    /** What a binder reads and the gauges it registers. */
    interface Source<K, S> {

        /**
         * Reads a new snapshot, or returns {@code null} while what it reads is not running yet. A thrown exception
         * keeps the previous snapshot and backs off.
         */
        @Nullable S load(S previous);

        /** The keys in {@code snapshot} that need gauges. */
        Collection<K> keys(S snapshot);

        /** Registers the gauges that do not depend on a key; called once per registry. */
        void registerFixedGauges(MeterRegistry registry);

        /** Registers the gauges for {@code key}; called once per registry and key. */
        void registerGauges(MeterRegistry registry, K key);
    }

    /** Refresh delay while waiting for what the binder reads to start. */
    static final long STARTUP_POLL_NANOS = Duration.ofMillis(250).toNanos();

    private static final Logger log = LoggerFactory.getLogger(BackgroundGaugeBinder.class);

    private final String name;
    private final Source<K, S> source;
    private final long refreshNanos;
    private final double backoffFactor;
    private final long maxRefreshNanos;
    private final LongSupplier nanoClock;

    private final Object refreshLock = new Object();
    private final Object lifecycleLock = new Object();
    private final List<Binding<K>> bindings = new CopyOnWriteArrayList<>();
    private final Set<K> knownKeys = ConcurrentHashMap.newKeySet();

    private volatile S latest;
    private volatile boolean refreshedOnce;
    private volatile long lastRefreshDurationNanos;
    private volatile long nextDelayNanos;
    private int consecutiveFailures;

    private @Nullable ScheduledExecutorService scheduler;
    private @Nullable ScheduledFuture<?> scheduled;
    private volatile boolean closed;

    /**
     * @param name names the refresh thread ({@code varde-<name>-metrics}) and log messages
     */
    BackgroundGaugeBinder(
        String name,
        Source<K, S> source,
        S empty,
        Duration refreshInterval,
        double backoffFactor,
        Duration maxRefreshInterval,
        LongSupplier nanoClock
    ) {
        this.name = Objects.requireNonNull(name, "name");
        this.source = Objects.requireNonNull(source, "source");
        this.latest = Objects.requireNonNull(empty, "empty");
        Objects.requireNonNull(refreshInterval, "refreshInterval");
        Objects.requireNonNull(maxRefreshInterval, "maxRefreshInterval");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        if (refreshInterval.isZero() || refreshInterval.isNegative()) {
            throw new IllegalArgumentException("refreshInterval must be > 0");
        }
        if (!Double.isFinite(backoffFactor) || backoffFactor < 1.0) {
            throw new IllegalArgumentException("backoffFactor must be finite and >= 1.0");
        }
        if (maxRefreshInterval.compareTo(refreshInterval) < 0) {
            throw new IllegalArgumentException("maxRefreshInterval must be >= refreshInterval");
        }
        this.refreshNanos = refreshInterval.toNanos();
        this.backoffFactor = backoffFactor;
        this.maxRefreshNanos = maxRefreshInterval.toNanos();
        this.nextDelayNanos = refreshNanos;
    }

    /** The latest snapshot, or the empty one before the first successful refresh. */
    S latest() {
        return latest;
    }

    /**
     * Registers the gauges on {@code registry}, refreshes once if nothing has been read yet, and starts the refresh
     * thread. Binding the same registry again does nothing.
     */
    void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        Binding<K> binding;
        synchronized (lifecycleLock) {
            for (Binding<K> existing : bindings) {
                if (existing.registry.equals(registry)) {
                    return;
                }
            }
            binding = new Binding<>(registry);
            bindings.add(binding);
        }
        source.registerFixedGauges(registry);
        for (K key : knownKeys) {
            register(binding, key);
        }
        if (!refreshedOnce) {
            refreshNow();
        }
        ensureSchedulerStarted();
    }

    /** Refreshes the snapshot now, on the calling thread, and registers gauges for any new keys. */
    void refreshNow() {
        synchronized (refreshLock) {
            long startedNanos = nanoClock.getAsLong();
            boolean failed = false;
            try {
                S next = source.load(latest);
                if (next == null) {
                    return;
                }
                latest = next;
                refreshedOnce = true;
                for (K key : source.keys(next)) {
                    knownKeys.add(key);
                    for (Binding<K> binding : bindings) {
                        register(binding, key);
                    }
                }
            } catch (RuntimeException e) {
                failed = true;
                refreshedOnce = true;
                log.debug("Failed to refresh Varde {} gauges: {}", name, e.getMessage());
            }
            long durationNanos = Math.max(0L, nanoClock.getAsLong() - startedNanos);
            lastRefreshDurationNanos = durationNanos;
            nextDelayNanos = computeNextDelayNanos(durationNanos, failed);
        }
    }

    /** Duration of the most recent refresh attempt (zero before the first refresh). */
    Duration lastRefreshDuration() {
        return Duration.ofNanos(lastRefreshDurationNanos);
    }

    /** Adaptive delay scheduled before the next background refresh. */
    Duration nextRefreshDelay() {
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

    private void register(Binding<K> binding, K key) {
        if (binding.registered.add(key)) {
            source.registerGauges(binding.registry, key);
        }
    }

    private void ensureSchedulerStarted() {
        synchronized (lifecycleLock) {
            if (closed || scheduler != null) {
                return;
            }
            ScheduledExecutorService exec = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "varde-" + name + "-metrics");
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
            refreshNow();
            delayNanos = refreshedOnce ? nextDelayNanos : Math.min(refreshNanos, STARTUP_POLL_NANOS);
        } catch (Throwable t) {
            log.debug("Unexpected error in Varde {} metrics scheduler: {}", name, t.getMessage());
            synchronized (refreshLock) {
                delayNanos = computeNextDelayNanos(0L, true);
                nextDelayNanos = delayNanos;
            }
        }
        synchronized (lifecycleLock) {
            ScheduledExecutorService exec = scheduler;
            if (!closed && exec != null) {
                scheduled = exec.schedule(this::backgroundTick, delayNanos, TimeUnit.NANOSECONDS);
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

    static Duration maxDuration(Duration a, Duration b) {
        return a.compareTo(b) >= 0 ? a : b;
    }

    private static final class Binding<K> {
        final MeterRegistry registry;
        final Set<K> registered = ConcurrentHashMap.newKeySet();

        Binding(MeterRegistry registry) {
            this.registry = registry;
        }
    }
}
