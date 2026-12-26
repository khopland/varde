package io.github.khopland.varde.quarkus.runtime;

import java.util.List;

import io.github.khopland.varde.Varde;
import io.github.khopland.varde.micrometer.VardeResilienceMetrics;
import io.github.khopland.varde.resilience.AdaptiveConcurrency;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.DeadLetterGuard;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;

import io.micrometer.core.instrument.MeterRegistry;
import io.quarkus.arc.All;
import jakarta.inject.Singleton;

/** Gauges of the {@code varde-resilience} beans. */
@Singleton
public final class ResilienceMetricsModule implements VardeModule {
    private final MeterRegistry registry;
    private final VardeResilienceMetrics metrics;

    ResilienceMetricsModule(MeterRegistry registry, @All List<CircuitBreaker> breakers, @All List<RateLimit> limits,
                            @All List<PrioritizingTaskLimiter> limiters, @All List<DeadLetterGuard> guards,
                            @All List<AdaptiveConcurrency> adaptive) {
        this.registry = registry;
        this.metrics = new VardeResilienceMetrics(breakers, limits, limiters, guards, adaptive);
    }

    @Override
    public void start(Varde varde) {
        metrics.bindTo(registry);
    }
}
