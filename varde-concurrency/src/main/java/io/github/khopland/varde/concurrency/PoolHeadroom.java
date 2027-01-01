package io.github.khopland.varde.concurrency;

import java.time.Duration;
import java.util.Objects;

import org.jetbrains.annotations.ApiStatus;
import org.jspecify.annotations.Nullable;

/**
 * Policy for protecting a shared JDBC connection pool from background worker saturation.
 *
 * <p>When pool utilization reaches {@link #maxUtilization()} or callers wait on a full pool
 * ({@code openConnections >= maximumSize && threadsAwaitingConnection > 0}, or recent wait spike
 * within Varde's 5-second wait window reaches {@link #maxWait()}), shedding activates and remains
 * active until utilization drops to or below {@link #resumeUtilization()} and wait pressure clears.
 */
@ApiStatus.Experimental
public final class PoolHeadroom {

    public static final double DEFAULT_MAX_UTILIZATION = 0.75;
    public static final Duration MIN_MAX_WAIT = Duration.ofMillis(50);
    public static final Duration DEFAULT_MAX_WAIT = Duration.ofMillis(100);
    public static final int DEFAULT_FLOOR_CONCURRENCY = 0;
    public static final Duration DEFAULT_DEFER_DELAY = Duration.ofMillis(200);
    public static final Duration DEFAULT_MAX_SHED_DURATION = Duration.ofSeconds(30);

    private static final PoolHeadroom DEFAULTS = builder().build();

    private final double maxUtilization;
    private final double resumeUtilization;
    private final Duration maxWait;
    private final int floorConcurrency;
    private final Duration deferDelay;
    private final Duration maxShedDuration;

    private PoolHeadroom(
        double maxUtilization,
        double resumeUtilization,
        Duration maxWait,
        int floorConcurrency,
        Duration deferDelay,
        Duration maxShedDuration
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
        if (maxWait.compareTo(MIN_MAX_WAIT) < 0) {
            throw new IllegalArgumentException(
                "maxWait must be >= " + MIN_MAX_WAIT.toMillis() + "ms (got " + maxWait + ")");
        }
        if (floorConcurrency < 0) {
            throw new IllegalArgumentException(
                "floorConcurrency must be >= 0 (got " + floorConcurrency + ")");
        }
        Objects.requireNonNull(deferDelay, "deferDelay");
        if (deferDelay.isNegative() || deferDelay.isZero()) {
            throw new IllegalArgumentException("deferDelay must be positive (got " + deferDelay + ")");
        }
        Objects.requireNonNull(maxShedDuration, "maxShedDuration");
        if (maxShedDuration.isNegative()) {
            throw new IllegalArgumentException("maxShedDuration must be >= 0 (got " + maxShedDuration + ")");
        }
        this.maxUtilization = maxUtilization;
        this.resumeUtilization = resumeUtilization;
        this.maxWait = maxWait;
        this.floorConcurrency = floorConcurrency;
        this.deferDelay = deferDelay;
        this.maxShedDuration = maxShedDuration;
    }

    /** Returns the default headroom policy (shed at 75%, resume at 65%, wait spike 100 ms, floor 0, max shed 30 s). */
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
            .deferDelay(deferDelay)
            .maxShedDuration(maxShedDuration);
    }

    /** Pool active/max fraction at or above which shedding engages (default {@code 0.75}). */
    public double maxUtilization() {
        return maxUtilization;
    }

    /** Pool active/max fraction at or below which shedding clears once waits stop (default {@code maxUtilization - 0.10}). */
    public double resumeUtilization() {
        return resumeUtilization;
    }

    /**
     * Recent connection-wait duration (observed within Varde's 5-second spike window while the pool
     * was full) at or above which shedding engages immediately (default {@code 100 ms}, minimum {@code 50 ms}).
     */
    public Duration maxWait() {
        return maxWait;
    }

    /**
     * Maximum in-flight tasks per topic allowed while shedding: {@code 0} defers all claims until
     * pressure drops (or {@link #maxShedDuration()} elapses); {@code >= 1} throttles down to that floor.
     */
    public int floorConcurrency() {
        return floorConcurrency;
    }

    /** How long deferred worker slots sleep before re-checking pool pressure unless woken earlier. */
    public Duration deferDelay() {
        return deferDelay;
    }

    /**
     * Safety valve against indefinite starvation when {@link #floorConcurrency()} is {@code 0}:
     * after shedding continuously for this long with no threads actively awaiting a connection,
     * one trickle task at a time is allowed through per topic while logging a warning.
     * {@link Duration#ZERO} disables the safety valve (default {@code 30 s}).
     */
    public Duration maxShedDuration() {
        return maxShedDuration;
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
            && deferDelay.equals(other.deferDelay)
            && maxShedDuration.equals(other.maxShedDuration);
    }

    @Override
    public int hashCode() {
        return Objects.hash(maxUtilization, resumeUtilization, maxWait, floorConcurrency, deferDelay, maxShedDuration);
    }

    @Override
    public String toString() {
        return "PoolHeadroom["
            + "maxUtilization=" + maxUtilization
            + ", resumeUtilization=" + resumeUtilization
            + ", maxWait=" + maxWait
            + ", floorConcurrency=" + floorConcurrency
            + ", deferDelay=" + deferDelay
            + ", maxShedDuration=" + maxShedDuration
            + ']';
    }

    public static final class Builder {
        private double maxUtilization = DEFAULT_MAX_UTILIZATION;
        private double resumeUtilization = -1.0;
        private Duration maxWait = DEFAULT_MAX_WAIT;
        private int floorConcurrency = DEFAULT_FLOOR_CONCURRENCY;
        private Duration deferDelay = DEFAULT_DEFER_DELAY;
        private Duration maxShedDuration = DEFAULT_MAX_SHED_DURATION;

        private Builder() {}

        public Builder maxUtilization(double maxUtilization) {
            this.maxUtilization = maxUtilization;
            return this;
        }

        public Builder resumeUtilization(double resumeUtilization) {
            this.resumeUtilization = resumeUtilization;
            return this;
        }

        /** Recent wait spike threshold; must be at least {@link PoolHeadroom#MIN_MAX_WAIT} (50 ms). */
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

        /**
         * Maximum continuous shedding duration before allowing 1 trickle task per topic when no
         * threads are actively awaiting a connection ({@link Duration#ZERO} disables; default {@code 30 s}).
         */
        public Builder maxShedDuration(Duration maxShedDuration) {
            this.maxShedDuration = Objects.requireNonNull(maxShedDuration, "maxShedDuration");
            return this;
        }

        public PoolHeadroom build() {
            double effectiveResume = resumeUtilization >= 0.0
                ? resumeUtilization
                : Math.max(0.0, maxUtilization - 0.10);
            return new PoolHeadroom(
                maxUtilization, effectiveResume, maxWait, floorConcurrency, deferDelay, maxShedDuration);
        }
    }
}
