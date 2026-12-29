package io.github.khopland.varde.micrometer;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.concurrency.AdaptiveConcurrency;
import io.github.khopland.varde.concurrency.PoolBackpressure;
import io.github.khopland.varde.extension.PoolUsage;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Micrometer {@link MeterBinder} for {@link AdaptiveConcurrency} and {@link PoolBackpressure}
 * extensions from {@code varde-concurrency}.
 */
public final class VardeConcurrencyMetrics implements MeterBinder {

    public static final String CONCURRENCY_LIMIT = "varde.concurrency.limit";
    public static final String CONCURRENCY_IN_FLIGHT = "varde.concurrency.in_flight";
    public static final String CONCURRENCY_DEFERRED = "varde.concurrency.deferred";
    public static final String CONCURRENCY_BACKPRESSURE = "varde.concurrency.backpressure";
    public static final String CONCURRENCY_LATENCY_TRIMS = "varde.concurrency.latency_trims";
    public static final String CONCURRENCY_POOL_SHED = "varde.concurrency.pool_shed";

    public static final String POOL_SHEDDING = "varde.pool.backpressure.shedding";
    public static final String POOL_UTILIZATION = "varde.pool.backpressure.utilization";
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
            Gauge.builder(CONCURRENCY_LIMIT, adaptive, AdaptiveConcurrency::totalLimit)
                .description("Sum of current adaptive concurrency limits across active limiters")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

            Gauge.builder(CONCURRENCY_IN_FLIGHT, adaptive, AdaptiveConcurrency::totalInFlight)
                .description("Current in-flight tasks tracked by this adaptive concurrency limiter")
                .tag(ObserverSupport.TAG_LIMITER, adaptive.name())
                .register(registry);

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

            FunctionCounter.builder(POOL_DEFERRED, guard, PoolBackpressure::deferredCount)
                .description("Claims deferred due to DB pool headroom pressure")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);

            FunctionCounter.builder(POOL_THROTTLED, guard, PoolBackpressure::throttledCount)
                .description("Claims narrowed to a shedding floor due to DB pool headroom pressure")
                .tag(ObserverSupport.TAG_LIMITER, guard.name())
                .register(registry);
        }
    }

    private static double utilization(PoolBackpressure guard) {
        PoolUsage usage = guard.snapshot().lastPoolUsage();
        return usage != null ? usage.utilization() : Double.NaN;
    }
}
