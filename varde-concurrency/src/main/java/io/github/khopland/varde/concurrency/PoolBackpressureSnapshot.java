package io.github.khopland.varde.concurrency;

import java.util.Objects;

import io.github.khopland.varde.extension.PoolUsage;

import org.jetbrains.annotations.ApiStatus;
import org.jspecify.annotations.Nullable;

/**
 * Immutable snapshot of {@link PoolBackpressure}'s current pool-protection state and counters.
 */
@ApiStatus.Experimental
public final class PoolBackpressureSnapshot {

    private final boolean shedding;
    private final @Nullable PoolUsage lastPoolUsage;
    private final String reason;
    private final long shedTransitions;
    private final long deferredClaims;
    private final long throttledClaims;

    PoolBackpressureSnapshot(
        boolean shedding,
        @Nullable PoolUsage lastPoolUsage,
        String reason,
        long shedTransitions,
        long deferredClaims,
        long throttledClaims
    ) {
        this.shedding = shedding;
        this.lastPoolUsage = lastPoolUsage;
        this.reason = Objects.requireNonNull(reason, "reason");
        this.shedTransitions = shedTransitions;
        this.deferredClaims = deferredClaims;
        this.throttledClaims = throttledClaims;
    }

    /** True when the guard is currently deferring or throttling claims due to pool pressure. */
    public boolean shedding() {
        return shedding;
    }

    /** Last sampled {@link PoolUsage}, or {@code null} if not yet sampled or unavailable. */
    public @Nullable PoolUsage lastPoolUsage() {
        return lastPoolUsage;
    }

    /** Human-readable explanation of the current healthy or shedding state. */
    public String reason() {
        return reason;
    }

    /** Total number of times shedding transitioned from healthy to active. */
    public long shedTransitions() {
        return shedTransitions;
    }

    /** Total number of claim attempts deferred because of pool pressure. */
    public long deferredClaims() {
        return deferredClaims;
    }

    /** Total number of claims narrowed to a topic's shedding floor because of pool pressure. */
    public long throttledClaims() {
        return throttledClaims;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof PoolBackpressureSnapshot other
            && shedding == other.shedding
            && shedTransitions == other.shedTransitions
            && deferredClaims == other.deferredClaims
            && throttledClaims == other.throttledClaims
            && Objects.equals(lastPoolUsage, other.lastPoolUsage)
            && reason.equals(other.reason);
    }

    @Override
    public int hashCode() {
        return Objects.hash(shedding, lastPoolUsage, reason, shedTransitions, deferredClaims, throttledClaims);
    }

    @Override
    public String toString() {
        return "PoolBackpressureSnapshot["
            + "shedding=" + shedding
            + ", lastPoolUsage=" + lastPoolUsage
            + ", reason=" + reason
            + ", shedTransitions=" + shedTransitions
            + ", deferredClaims=" + deferredClaims
            + ", throttledClaims=" + throttledClaims
            + ']';
    }
}
