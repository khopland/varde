package io.github.khopland.varde.micrometer;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

import io.github.khopland.varde.ratelimit.RateLimit;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Micrometer {@link MeterBinder} for the {@link RateLimit}s of {@code varde-ratelimit}:
 * {@code varde.rate_limit.deferred} (counter of deferred claims) and
 * {@code varde.rate_limit.permits} (configured permits gauge).
 */
public final class VardeRateLimitMetrics implements MeterBinder {

    public static final String RL_DEFERRED = "varde.rate_limit.deferred";
    public static final String RL_PERMITS = "varde.rate_limit.permits";

    private final List<RateLimit> rateLimits;

    public VardeRateLimitMetrics(Collection<RateLimit> rateLimits) {
        this.rateLimits = List.copyOf(Objects.requireNonNull(rateLimits, "rateLimits"));
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        for (RateLimit limit : rateLimits) {
            FunctionCounter.builder(RL_DEFERRED, limit, RateLimit::deferredCount)
                .description("Claims deferred by this rate limit on this node")
                .tag(ObserverSupport.TAG_LIMITER, limit.name())
                .register(registry);

            Gauge.builder(RL_PERMITS, limit, RateLimit::permits)
                .description("Configured permits per period for this rate limit")
                .tag(ObserverSupport.TAG_LIMITER, limit.name())
                .register(registry);
        }
    }
}
