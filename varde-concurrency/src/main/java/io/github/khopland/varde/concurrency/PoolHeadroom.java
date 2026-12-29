package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Policy for protecting a shared JDBC connection pool from background worker saturation.
 *
 * <p>When pool utilization reaches {@link #maxUtilization()} or callers wait on the pool
 * ({@code threadsAwaitingConnection > 0} or recent wait reaches {@link #maxWait()}), shedding
 * activates and remains active until utilization drops to or below {@link #resumeUtilization()}
 * and wait pressure clears.
 */
public final class PoolHeadroom {

    public static final double DEFAULT_MAX_UTILIZATION = 0.75;
    public static final Duration DEFAULT_MAX_WAIT = Duration.ofMillis(100);
    public static final int DEFAULT_FLOOR_CONCURRENCY = 0;
    public static final Duration DEFAULT_DEFER_DELAY = Duration.ofMillis(200);

    private static final PoolHeadroom DEFAULTS = builder().build();

    private final double maxUtilization;
    private final double resumeUtilization;
    private final Duration maxWait;
    private final int floorConcurrency;
    private final Duration deferDelay;

    private PoolHeadroom(
        double maxUtilization,
        double resumeUtilization,
        Duration maxWait,
        int floorConcurrency,
        Duration deferDelay
    ) {
        if (!Double.isFinite(maxUtilization) || maxUtilization <= 0.0 || maxUtilization > 1.0) {
            throw new IllegalArgumentException(
                "maxUtilization must be in (0.0, 1.0] (got " + maxUtilization + ")");
        }
        if (!Double.isFinite(resumeUtilization) || resumeUtilization < 0.0 || resumeUtilization >= maxUtilization) {
            throw new IllegalArgumentException(
                "resumeUtilization must be in [0.0, maxUtilization) (got " + resumeUtilization
                    + ", maxUtilization=" + maxUtilization + ")");
        }
        Objects.requireNonNull(maxWait, "maxWait");
        if (maxWait.isNegative() || maxWait.isZero()) {
            throw new IllegalArgumentException("maxWait must be positive (got " + maxWait + ")");
        }
        if (floorConcurrency < 0) {
            throw new IllegalArgumentException(
                "floorConcurrency must be >= 0 (got " + floorConcurrency + ")");
        }
        Objects.requireNonNull(deferDelay, "deferDelay");
        if (deferDelay.isNegative() || deferDelay.isZero()) {
            throw new IllegalArgumentException("deferDelay must be positive (got " + deferDelay + ")");
        }
        this.maxUtilization = maxUtilization;
        this.resumeUtilization = resumeUtilization;
        this.maxWait = maxWait;
        this.floorConcurrency = floorConcurrency;
        this.deferDelay = deferDelay;
    }

    /** Returns the default headroom policy (shed at 75%, resume at 65%, wait spike 100 ms, floor 0). */
    public static PoolHeadroom defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
            .maxUtilization(maxUtilization)
            .resumeUtilization(resumeUtilization)
            .maxWait(maxWait)
            .floorConcurrency(floorConcurrency)
            .deferDelay(deferDelay);
    }

    /** Pool active/max fraction at or above which shedding engages (default {@code 0.75}). */
    public double maxUtilization() {
        return maxUtilization;
    }

    /** Pool active/max fraction at or below which shedding clears once waits stop (default {@code maxUtilization - 0.10}). */
    public double resumeUtilization() {
        return resumeUtilization;
    }

    /** Recent connection-wait duration at or above which shedding engages immediately (default {@code 100 ms}). */
    public Duration maxWait() {
        return maxWait;
    }

    /**
     * Maximum in-flight tasks per topic allowed while shedding: {@code 0} defers all claims until
     * pressure drops; {@code >= 1} throttles down to that floor.
     */
    public int floorConcurrency() {
        return floorConcurrency;
    }

    /** How long deferred worker slots sleep before re-checking pool pressure unless woken earlier. */
    public Duration deferDelay() {
        return deferDelay;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof PoolHeadroom other
            && Double.compare(maxUtilization, other.maxUtilization) == 0
            && Double.compare(resumeUtilization, other.resumeUtilization) == 0
            && floorConcurrency == other.floorConcurrency
            && maxWait.equals(other.maxWait)
            && deferDelay.equals(other.deferDelay);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxUtilization, resumeUtilization, maxWait, floorConcurrency, deferDelay);
    }

    @Override
    public String toString() {
        return "PoolHeadroom["
            + "maxUtilization=" + maxUtilization
            + ", resumeUtilization=" + resumeUtilization
            + ", maxWait=" + maxWait
            + ", floorConcurrency=" + floorConcurrency
            + ", deferDelay=" + deferDelay
            + ']';
    }

    public static final class Builder {
        private double maxUtilization = DEFAULT_MAX_UTILIZATION;
        private double resumeUtilization = -1.0;
        private Duration maxWait = DEFAULT_MAX_WAIT;
        private int floorConcurrency = DEFAULT_FLOOR_CONCURRENCY;
        private Duration deferDelay = DEFAULT_DEFER_DELAY;

        private Builder() {}

        public Builder maxUtilization(double maxUtilization) {
            this.maxUtilization = maxUtilization;
            return this;
        }

        public Builder resumeUtilization(double resumeUtilization) {
            this.resumeUtilization = resumeUtilization;
            return this;
        }

        public Builder maxWait(Duration maxWait) {
            this.maxWait = Objects.requireNonNull(maxWait, "maxWait");
            return this;
        }

        public Builder floorConcurrency(int floorConcurrency) {
            this.floorConcurrency = floorConcurrency;
            return this;
        }

        public Builder deferDelay(Duration deferDelay) {
            this.deferDelay = Objects.requireNonNull(deferDelay, "deferDelay");
            return this;
        }

        public PoolHeadroom build() {
            double effectiveResume = resumeUtilization >= 0.0
                ? resumeUtilization
                : Math.max(0.0, maxUtilization - 0.10);
            return new PoolHeadroom(maxUtilization, effectiveResume, maxWait, floorConcurrency, deferDelay);
        }
    }
}
