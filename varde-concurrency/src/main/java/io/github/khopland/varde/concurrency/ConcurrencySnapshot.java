package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Immutable point-in-time snapshot of an {@link AdaptiveConcurrency} limiter's state and counters.
 */
public final class ConcurrencySnapshot {

    /** Operating mode of the adaptive concurrency controller at the time of the snapshot. */
    public enum State {
        /** Normal AIMD / Vegas operation. */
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
    private final @Nullable Duration baselineRtt;
    private final @Nullable Duration smoothedRtt;
    private final State state;
    private final Duration stateRemaining;
    private final long healthyCompletions;
    private final long backpressureEvents;
    private final long latencyTrimEvents;
    private final long deferredClaims;
    private final long poolShedEvents;
    private final int liveNodes;

    ConcurrencySnapshot(
        int currentLimit,
        int effectiveCeiling,
        int minConcurrency,
        int maxConcurrency,
        int inFlight,
        @Nullable Duration baselineRtt,
        @Nullable Duration smoothedRtt,
        State state,
        Duration stateRemaining,
        long healthyCompletions,
        long backpressureEvents,
        long latencyTrimEvents,
        long deferredClaims,
        long poolShedEvents,
        int liveNodes
    ) {
        this.currentLimit = currentLimit;
        this.effectiveCeiling = effectiveCeiling;
        this.minConcurrency = minConcurrency;
        this.maxConcurrency = maxConcurrency;
        this.inFlight = inFlight;
        this.baselineRtt = baselineRtt;
        this.smoothedRtt = smoothedRtt;
        this.state = Objects.requireNonNull(state, "state");
        this.stateRemaining = Objects.requireNonNull(stateRemaining, "stateRemaining");
        this.healthyCompletions = healthyCompletions;
        this.backpressureEvents = backpressureEvents;
        this.latencyTrimEvents = latencyTrimEvents;
        this.deferredClaims = deferredClaims;
        this.poolShedEvents = poolShedEvents;
        this.liveNodes = liveNodes;
    }

    /** Current adaptive concurrency limit (integer permits available to run concurrently). */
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

    /** Configured per-node maximum concurrency ceiling. */
    public int maxConcurrency() {
        return maxConcurrency;
    }

    /** Currently reserved/running claimed tasks tracked by the limiter. */
    public int inFlight() {
        return inFlight;
    }

    /** Observed minimum/baseline handler RTT, or {@code null} if no positive latency has been measured yet. */
    public @Nullable Duration baselineRtt() {
        return baselineRtt;
    }

    /** Smoothed (EWMA) handler RTT, or {@code null} if no positive latency has been measured yet. */
    public @Nullable Duration smoothedRtt() {
        return smoothedRtt;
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

    /** Total backpressure events (explicit retries/timeouts/failures and latency trims) observed. */
    public long backpressureEvents() {
        return backpressureEvents;
    }

    /** Subset of {@link #backpressureEvents()} caused by rising latency relative to baseline RTT. */
    public long latencyTrimEvents() {
        return latencyTrimEvents;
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
            && latencyTrimEvents == other.latencyTrimEvents
            && deferredClaims == other.deferredClaims
            && poolShedEvents == other.poolShedEvents
            && liveNodes == other.liveNodes
            && Objects.equals(baselineRtt, other.baselineRtt)
            && Objects.equals(smoothedRtt, other.smoothedRtt)
            && state == other.state
            && stateRemaining.equals(other.stateRemaining);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            currentLimit, effectiveCeiling, minConcurrency, maxConcurrency, inFlight,
            baselineRtt, smoothedRtt, state, stateRemaining,
            healthyCompletions, backpressureEvents, latencyTrimEvents,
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
            + ", baselineRtt=" + baselineRtt
            + ", smoothedRtt=" + smoothedRtt
            + ", state=" + state
            + ", stateRemaining=" + stateRemaining
            + ", healthyCompletions=" + healthyCompletions
            + ", backpressureEvents=" + backpressureEvents
            + ", latencyTrimEvents=" + latencyTrimEvents
            + ", deferredClaims=" + deferredClaims
            + ", poolShedEvents=" + poolShedEvents
            + ", liveNodes=" + liveNodes
            + ']';
    }
}
