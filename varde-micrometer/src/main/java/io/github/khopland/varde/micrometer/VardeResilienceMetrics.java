package io.github.khopland.varde.micrometer;

import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.resilience.AdaptiveConcurrency;
import io.github.khopland.varde.resilience.CircuitBreaker;
import io.github.khopland.varde.resilience.DeadLetterGuard;
import io.github.khopland.varde.resilience.PrioritizingTaskLimiter;
import io.github.khopland.varde.resilience.RateLimit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Micrometer {@link MeterBinder} for {@code varde-resilience} extensions:
 * <ul>
 *   <li>{@link CircuitBreaker}: {@code varde.resilience.circuit_breaker.open} (gauge of open circuits),
 *       {@code varde.resilience.circuit_breaker.half_open} (gauge of half-open circuits), and
 *       {@code varde.resilience.circuit_breaker.transitions} (counter of state transitions tagged by
 *       {@code breaker}, {@code topic}, {@code from}, {@code to}).</li>
 *   <li>{@link RateLimit}: {@code varde.resilience.rate_limit.deferred} (counter of deferred claims)
 *       and {@code varde.resilience.rate_limit.permits} (configured permits gauge).</li>
 *   <li>{@link PrioritizingTaskLimiter}: {@code varde.resilience.limiter.in_use},
 *       {@code varde.resilience.limiter.available}, {@code varde.resilience.limiter.max},
 *       {@code varde.resilience.limiter.waiting}, and {@code varde.resilience.limiter.deferred}.</li>
 *   <li>{@link DeadLetterGuard}: {@code varde.resilience.dead_letter_guard.trips} (counter of topics it paused).</li>
 *   <li>{@link AdaptiveConcurrency}: {@code varde.resilience.adaptive.limit} (how many tasks of a {@code topic} may run at once,
 *       from its first overload on) and {@code varde.resilience.adaptive.cuts} (counter of overloads that lowered it).</li>
 * </ul>
 */
public final class VardeResilienceMetrics implements MeterBinder {

    public static final String CB_OPEN = "varde.resilience.circuit_breaker.open";
    public static final String CB_HALF_OPEN = "varde.resilience.circuit_breaker.half_open";
    public static final String CB_TRANSITIONS = "varde.resilience.circuit_breaker.transitions";

    public static final String RL_DEFERRED = "varde.resilience.rate_limit.deferred";
    public static final String RL_PERMITS = "varde.resilience.rate_limit.permits";

    public static final String LIMITER_IN_USE = "varde.resilience.limiter.in_use";
    public static final String LIMITER_AVAILABLE = "varde.resilience.limiter.available";
    public static final String LIMITER_MAX = "varde.resilience.limiter.max";
    public static final String LIMITER_WAITING = "varde.resilience.limiter.waiting";
    public static final String LIMITER_DEFERRED = "varde.resilience.limiter.deferred";

    public static final String GUARD_TRIPS = "varde.resilience.dead_letter_guard.trips";

    public static final String ADAPTIVE_LIMIT = "varde.resilience.adaptive.limit";
    public static final String ADAPTIVE_CUTS = "varde.resilience.adaptive.cuts";

    private final List<CircuitBreaker> circuitBreakers;
    private final List<RateLimit> rateLimits;
    private final List<PrioritizingTaskLimiter> limiters;
    private final List<DeadLetterGuard> guards;
    private final List<AdaptiveConcurrency> adaptive;

    public VardeResilienceMetrics(
        Collection<CircuitBreaker> circuitBreakers,
        Collection<RateLimit> rateLimits,
        Collection<PrioritizingTaskLimiter> limiters,
        Collection<DeadLetterGuard> guards
    ) {
        this(circuitBreakers, rateLimits, limiters, guards, List.of());
    }

    public VardeResilienceMetrics(
        Collection<CircuitBreaker> circuitBreakers,
        Collection<RateLimit> rateLimits,
        Collection<PrioritizingTaskLimiter> limiters,
        Collection<DeadLetterGuard> guards,
        Collection<AdaptiveConcurrency> adaptive
    ) {
        this.circuitBreakers = List.copyOf(Objects.requireNonNull(circuitBreakers, "circuitBreakers"));
        this.rateLimits = List.copyOf(Objects.requireNonNull(rateLimits, "rateLimits"));
        this.limiters = List.copyOf(Objects.requireNonNull(limiters, "limiters"));
        this.guards = List.copyOf(Objects.requireNonNull(guards, "guards"));
        this.adaptive = List.copyOf(Objects.requireNonNull(adaptive, "adaptive"));
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Objects.requireNonNull(registry, "registry");
        Map<String, Counter> transitions = new ConcurrentHashMap<>();

        for (CircuitBreaker breaker : circuitBreakers) {
            Gauge.builder(CB_OPEN, breaker, b -> countByState(b, CircuitBreaker.State.OPEN))
                .description("Number of topics whose circuit is currently OPEN")
                .tag("breaker", breaker.name())
                .register(registry);

            Gauge.builder(CB_HALF_OPEN, breaker, b -> countByState(b, CircuitBreaker.State.HALF_OPEN))
                .description("Number of topics whose circuit is currently HALF_OPEN")
                .tag("breaker", breaker.name())
                .register(registry);

            breaker.addStateChangeListener((breakerName, topic, from, to) -> {
                String fromTag = from.name().toLowerCase(Locale.ROOT);
                String toTag = to.name().toLowerCase(Locale.ROOT);
                transitions.computeIfAbsent(breakerName + ":" + topic + ":" + fromTag + ":" + toTag, _ ->
                    Counter.builder(CB_TRANSITIONS)
                        .description("Circuit breaker state transitions")
                        .tag("breaker", breakerName)
                        .tag("topic", topic)
                        .tag("from", fromTag)
                        .tag("to", toTag)
                        .register(registry)
                ).increment();
            });
        }

        for (RateLimit limit : rateLimits) {
            FunctionCounter.builder(RL_DEFERRED, limit, RateLimit::deferredCount)
                .description("Claims deferred by this rate limit on this node")
                .tag("limiter", limit.name())
                .register(registry);

            Gauge.builder(RL_PERMITS, limit, RateLimit::permits)
                .description("Configured permits per period for this rate limit")
                .tag("limiter", limit.name())
                .register(registry);
        }

        for (PrioritizingTaskLimiter limiter : limiters) {
            Gauge.builder(LIMITER_IN_USE, limiter, PrioritizingTaskLimiter::inUsePermits)
                .description("Permits currently held by claimed or running tasks")
                .tag("limiter", limiter.name())
                .register(registry);

            Gauge.builder(LIMITER_AVAILABLE, limiter, PrioritizingTaskLimiter::availablePermits)
                .description("Permits currently available in this limiter")
                .tag("limiter", limiter.name())
                .register(registry);

            Gauge.builder(LIMITER_MAX, limiter, PrioritizingTaskLimiter::maxPermits)
                .description("Maximum concurrent task permits in this limiter")
                .tag("limiter", limiter.name())
                .register(registry);

            Gauge.builder(LIMITER_WAITING, limiter, PrioritizingTaskLimiter::waitingTopicCount)
                .description("Topics currently waiting for permits in this limiter")
                .tag("limiter", limiter.name())
                .register(registry);

            FunctionCounter.builder(LIMITER_DEFERRED, limiter, PrioritizingTaskLimiter::deferredCount)
                .description("Claims deferred by this prioritizing task limiter")
                .tag("limiter", limiter.name())
                .register(registry);
        }

        for (DeadLetterGuard guard : guards) {
            FunctionCounter.builder(GUARD_TRIPS, guard, DeadLetterGuard::tripCount)
                .description("Times this guard paused a topic because of its dead letters")
                .tag("guard", guard.name())
                .register(registry);
        }

        for (AdaptiveConcurrency extension : adaptive) {
            FunctionCounter.builder(ADAPTIVE_CUTS, extension, AdaptiveConcurrency::cutCount)
                .description("Times that fewer tasks were let run at once because of an overload")
                .tag("limiter", extension.name())
                .register(registry);

            extension.addLimitListener((name, topic, _) -> // the registry keeps the first gauge with these tags
                Gauge.builder(ADAPTIVE_LIMIT, extension, e -> e.limit(topic).orElse(0))
                    .description("Tasks of this topic that may run at once on this node, or 0 if there is no limit")
                    .tag("limiter", name)
                    .tag("topic", topic)
                    .register(registry));
        }
    }

    private static long countByState(CircuitBreaker breaker, CircuitBreaker.State target) {
        long count = 0;
        for (CircuitBreaker.State s : breaker.states().values()) {
            if (s == target) {
                count++;
            }
        }
        return count;
    }
}
