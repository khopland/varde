package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Objects;

import org.jetbrains.annotations.ApiStatus;
import org.jspecify.annotations.Nullable;

/**
 * Immutable point-in-time snapshot of an {@link AdaptiveConcurrency} limiter's state and counters.
 */
@ApiStatus.Experimental
public final class ConcurrencySnapshot {

    /** Operating mode of the adaptive concurrency controller at the time of the snapshot. */
    public enum State {
        /** Normal AIMD operation. */
        NORMAL,
        /** Ramp-up cooldown after a multiplicative backpressure drop; claims still proceed at the reduced limit. */
        COOLDOWN,
        /** Explicit claim pause triggered by a {@code Decision.Retry} with {@code retryAfter}. */
        BACKOFF_PAUSE,
        /** Claims are being deferred or floored due to database connection-pool headroom pressure. */
        POOL_SHED
    }

    private final int currentLimit;
    private final int effectiveCeiling;
    private final int minConcurrency;
    private final int maxConcurrency;
    private final int inFlight;
    private final State state;
    private final Duration stateRemaining;
    private final long healthyCompletions;
    private final long backpressureEvents;
    private final long deferredClaims;
    private final long poolShedEvents;
    private final int liveNodes;

    ConcurrencySnapshot(
        int currentLimit,
        int effectiveCeiling,
        int minConcurrency,
        int maxConcurrency,
        int inFlight,
        State state,
        Duration stateRemaining,
        long healthyCompletions,
        long backpressureEvents,
        long deferredClaims,
        long poolShedEvents,
        int liveNodes
    ) {
        this.currentLimit = currentLimit;
        this.effectiveCeiling = effectiveCeiling;
        this.minConcurrency = minConcurrency;
        this.maxConcurrency = maxConcurrency;
        this.inFlight = inFlight;
        this.state = Objects.requireNonNull(state, "state");
        this.stateRemaining = Objects.requireNonNull(stateRemaining, "stateRemaining");
        this.healthyCompletions = healthyCompletions;
        this.backpressureEvents = backpressureEvents;
        this.deferredClaims = deferredClaims;
        this.poolShedEvents = poolShedEvents;
        this.liveNodes = liveNodes;
    }

    /** Current adaptive concurrency limit (integer permits available concurrently: tasks, or batches for {@code BatchHandler} topics). */
    public int currentLimit() {
        return currentLimit;
    }

    /**
     * Effective upper bound for this node (equal to {@link #maxConcurrency()}, or the node's
     * cluster fair share when {@code globalMaxConcurrency} is configured).
     */
    public int effectiveCeiling() {
        return effectiveCeiling;
    }

    /** Configured minimum concurrency floor. */
    public int minConcurrency() {
        return minConcurrency;
    }

    /** Active per-node maximum concurrency ceiling (configured default or active database override). */
    public int maxConcurrency() {
        return maxConcurrency;
    }

    /** Currently reserved/running permits tracked by the limiter (tasks, or active batches for {@code BatchHandler} topics). */
    public int inFlight() {
        return inFlight;
    }

    /** Current limiter state. */
    public State state() {
        return state;
    }

    /** Remaining duration in {@link State#COOLDOWN} or {@link State#BACKOFF_PAUSE}, or {@link Duration#ZERO}. */
    public Duration stateRemaining() {
        return stateRemaining;
    }

    /** Total healthy task/batch completions observed. */
    public long healthyCompletions() {
        return healthyCompletions;
    }

    /** Total backpressure events observed. */
    public long backpressureEvents() {
        return backpressureEvents;
    }

    /** Total claims deferred because permits were exhausted, paused, or pool-shed. */
    public long deferredClaims() {
        return deferredClaims;
    }

    /** Total claims deferred or floored because of database pool headroom pressure. */
    public long poolShedEvents() {
        return poolShedEvents;
    }

    /** Live nodes last observed for cluster fair-share calculation ({@code 1} when cluster cap is unused). */
    public int liveNodes() {
        return liveNodes;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof ConcurrencySnapshot other
            && currentLimit == other.currentLimit
            && effectiveCeiling == other.effectiveCeiling
            && minConcurrency == other.minConcurrency
            && maxConcurrency == other.maxConcurrency
            && inFlight == other.inFlight
            && healthyCompletions == other.healthyCompletions
            && backpressureEvents == other.backpressureEvents
            && deferredClaims == other.deferredClaims
            && poolShedEvents == other.poolShedEvents
            && liveNodes == other.liveNodes
            && state == other.state
            && stateRemaining.equals(other.stateRemaining);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            currentLimit, effectiveCeiling, minConcurrency, maxConcurrency, inFlight,
            state, stateRemaining, healthyCompletions, backpressureEvents,
            deferredClaims, poolShedEvents, liveNodes
        );
    }

    @Override
    public String toString() {
        return "ConcurrencySnapshot["
            + "currentLimit=" + currentLimit
            + ", effectiveCeiling=" + effectiveCeiling
            + ", minConcurrency=" + minConcurrency
            + ", maxConcurrency=" + maxConcurrency
            + ", inFlight=" + inFlight
            + ", state=" + state
            + ", stateRemaining=" + stateRemaining
            + ", healthyCompletions=" + healthyCompletions
            + ", backpressureEvents=" + backpressureEvents
            + ", deferredClaims=" + deferredClaims
            + ", poolShedEvents=" + poolShedEvents
            + ", liveNodes=" + liveNodes
            + ']';
    }
}
