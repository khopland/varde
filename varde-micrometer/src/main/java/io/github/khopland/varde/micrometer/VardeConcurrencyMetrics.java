package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.ConcurrencySnapshot;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.extension.PoolUsage;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Micrometer {@link MeterBinder} for {@link AdaptiveConcurrency} and {@link PoolBackpressure}
 * extensions from {@code varde-concurrency}.
 *
 * <p>Give each extension instance a distinct {@code name(...)} so meters do not collide under the
 * {@code limiter} tag. Per-topic gauges ({@code limit}, {@code in_flight}, {@code rtt.seconds},
 * {@code state}) carry a bounded-cardinality {@code topic} tag ({@code "shared"} in shared mode)
 * and register automatically as topics bind at startup.
 */
public final class VardeConcurrencyMetrics implements MeterBinder {

    public static final String CONCURRENCY_LIMIT = "varde.concurrency.limit";
    public static final String CONCURRENCY_IN_FLIGHT = "varde.concurrency.in_flight";
    public static final String CONCURRENCY_RTT_SECONDS = "varde.concurrency.rtt.seconds";
    public static final String CONCURRENCY_STATE = "varde.concurrency.state";
    public static final String CONCURRENCY_DEFERRED = "varde.concurrency.deferred";
    public static final String CONCURRENCY_BACKPRESSURE = "varde.concurrency.backpressure";
    public static final String CONCURRENCY_LATENCY_TRIMS = "varde.concurrency.latency_trims";
    public static final String CONCURRENCY_POOL_SHED = "varde.concurrency.pool_shed";

    public static final String POOL_SHEDDING = "varde.pool.backpressure.shedding";
    public static final String POOL_UTILIZATION = "varde.pool.backpressure.utilization";
    public static final String POOL_SHED_TRANSITIONS = "varde.pool.backpressure.shed_transitions";
    public static final String POOL_DEFERRED = "varde.pool.backpressure.deferred";
    public static final String POOL_THROTTLED = "varde.pool.backpressure.throttled";

    private final List<AdaptiveConcurrency> adaptiveLimiters;
    private final List<PoolBackpressure> poolGuards;

    public VardeConcurrencyMetrics(
        Collection<AdaptiveConcurrency> adaptiveLimiters,
        Collection<PoolBackpressure> poolGuards
    ) {
        this.adaptiveLimiters = List.copyOf(Objects.requireNonNull(adaptiveLimiters, "adaptiveLimiters"));
        this.poolGuards = List.copyOf(Objects.requireNonNull(poolGuards, "poolGuards"));
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        for (AdaptiveConcurrency adaptive : adaptiveLimiters) {
            FunctionCounter.builder(CONCURRENCY_DEFERRED, adaptive, AdaptiveConcurrency::deferredCount)
                .description("Claims deferred by this adaptive concurrency limiter")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

            FunctionCounter.builder(CONCURRENCY_BACKPRESSURE, adaptive, AdaptiveConcurrency::backpressureCount)
                .description("Backpressure events (retries, timeouts, and latency trims) observed")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

            FunctionCounter.builder(CONCURRENCY_LATENCY_TRIMS, adaptive, AdaptiveConcurrency::latencyTrimCount)
                .description("Concurrency trims triggered by rising handler latency")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

            FunctionCounter.builder(CONCURRENCY_POOL_SHED, adaptive, AdaptiveConcurrency::poolShedCount)
                .description("Claims deferred or floored due to integrated DB pool headroom pressure")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

            adaptive.onLimiterBound(label -> bindTopicGauges(registry, adaptive, label));
        }

        for (PoolBackpressure guard : poolGuards) {
            Gauge.builder(POOL_SHEDDING, guard, g -> g.snapshot().shedding() ? 1.0 : 0.0)
                .description("Whether DB pool backpressure shedding is currently active (1=shedding, 0=healthy)")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);

            Gauge.builder(POOL_UTILIZATION, guard, VardeConcurrencyMetrics::utilization)
                .description("Last sampled DB pool utilization ratio in [0.0, 1.0]")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);

            FunctionCounter.builder(POOL_SHED_TRANSITIONS, guard, PoolBackpressure::shedTransitions)
                .description("Number of times DB pool shedding transitioned from healthy to active")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);

            FunctionCounter.builder(POOL_DEFERRED, guard, PoolBackpressure::deferredCount)
                .description("Claim attempts deferred due to DB pool headroom pressure")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);

            FunctionCounter.builder(POOL_THROTTLED, guard, PoolBackpressure::throttledCount)
                .description("Claims narrowed to a shedding floor due to DB pool headroom pressure")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);
        }
    }

    private static void bindTopicGauges(MeterRegistry registry, AdaptiveConcurrency adaptive, String label) {
        Gauge.builder(CONCURRENCY_LIMIT, adaptive, a -> currentLimit(a, label))
            .description("Current adaptive concurrency limit for this topic (or shared limiter)")
            .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
            .tag(ObserverSupport.TAG_TOPIC, label)
            .register(registry);

        Gauge.builder(CONCURRENCY_IN_FLIGHT, adaptive, a -> currentInFlight(a, label))
            .description("Current in-flight tasks tracked for this topic (or shared limiter)")
            .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
            .tag(ObserverSupport.TAG_TOPIC, label)
            .register(registry);

        Gauge.builder(CONCURRENCY_RTT_SECONDS, adaptive, a -> currentRttSeconds(a, label))
            .description("Smoothed handler RTT in seconds for this topic (or shared limiter)")
            .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
            .tag(ObserverSupport.TAG_TOPIC, label)
            .register(registry);

        Gauge.builder(CONCURRENCY_STATE, adaptive, a -> currentState(a, label))
            .description("Limiter state code (0=NORMAL, 1=COOLDOWN, 2=BACKOFF_PAUSE, 3=POOL_SHED)")
            .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
            .tag(ObserverSupport.TAG_TOPIC, label)
            .register(registry);
    }

    private static double currentLimit(AdaptiveConcurrency adaptive, String label) {
        ConcurrencySnapshot snap = adaptive.snapshotByLabel(label);
        return snap != null ? snap.currentLimit() : Double.NaN;
    }

    private static double currentInFlight(AdaptiveConcurrency adaptive, String label) {
        ConcurrencySnapshot snap = adaptive.snapshotByLabel(label);
        return snap != null ? snap.inFlight() : Double.NaN;
    }

    private static double currentRttSeconds(AdaptiveConcurrency adaptive, String label) {
        ConcurrencySnapshot snap = adaptive.snapshotByLabel(label);
        Duration rtt = snap != null ? snap.smoothedRtt() : null;
        return rtt != null ? rtt.toNanos() / 1_000_000_000.0 : Double.NaN;
    }

    private static double currentState(AdaptiveConcurrency adaptive, String label) {
        ConcurrencySnapshot snap = adaptive.snapshotByLabel(label);
        if (snap == null) {
            return Double.NaN;
        }
        return switch (snap.state()) {
            case NORMAL -> 0.0;
            case COOLDOWN -> 1.0;
            case BACKOFF_PAUSE -> 2.0;
            case POOL_SHED -> 3.0;
        };
    }

    private static double utilization(PoolBackpressure guard) {
        PoolUsage usage = guard.snapshot().lastPoolUsage();
        return usage != null ? usage.utilization() : Double.NaN;
    }
}
