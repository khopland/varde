package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * Pacing options for {@link TaskAdmin#revive(ReviveOptions)}.
 */
public final class ReviveOptions {

    private final @Nullable Double ratePerSecond;
    private final int burst;
    private final @Nullable Instant startAt;

    ReviveOptions(@Nullable Double ratePerSecond, int burst, @Nullable Instant startAt) {
        if (ratePerSecond != null && (!Double.isFinite(ratePerSecond) || ratePerSecond <= 0.0)) {
            throw new IllegalArgumentException("ratePerSecond must be finite and > 0: " + ratePerSecond);
        }
        if (burst < 1) {
            throw new IllegalArgumentException("burst must be >= 1: " + burst);
        }
        this.ratePerSecond = ratePerSecond;
        this.burst = burst;
        this.startAt = startAt;
    }

    /** Tasks revived per second, or {@code null} to revive immediately. */
    @JsonProperty("ratePerSecond")
    public @Nullable Double ratePerSecond() {
        return ratePerSecond;
    }

    /** Tasks released per tick when {@code ratePerSecond} is set ({@code >= 1}). */
    @JsonProperty("burst")
    public int burst() {
        return burst;
    }

    /**
     * Earliest {@code run_at} for the first revived task, or {@code null} for now; pass
     * {@link ReviveResult#nextRunAt()} from the previous page to chain multi-page revives.
     */
    @JsonProperty("startAt")
    public @Nullable Instant startAt() {
        return startAt;
    }

    /** Revives all matching dead letters immediately. */
    public static ReviveOptions immediate() {
        return new ReviveOptions(null, 1, null);
    }

    /** Revives matching dead letters staggered at {@code tasksPerSecond} (1 task per tick). */
    public static ReviveOptions atRate(double tasksPerSecond) {
        return new ReviveOptions(tasksPerSecond, 1, null);
    }

    /** Revives matching dead letters staggered at {@code tasksPerSecond} in bursts of {@code burst}. */
    public static ReviveOptions atRate(double tasksPerSecond, int burst) {
        return new ReviveOptions(tasksPerSecond, burst, null);
    }

    /** Returns a copy starting at {@code startAt} (typically {@link ReviveResult#nextRunAt()} of the previous page). */
    public ReviveOptions withStartAt(@Nullable Instant startAt) {
        return new ReviveOptions(ratePerSecond, burst, startAt);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof ReviveOptions other
            && Objects.equals(ratePerSecond, other.ratePerSecond)
            && burst == other.burst
            && Objects.equals(startAt, other.startAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(ratePerSecond, burst, startAt);
    }

    @Override
    public String toString() {
        return "ReviveOptions["
            + "ratePerSecond=" + ratePerSecond
            + ", burst=" + burst
            + ", startAt=" + startAt
            + ']';
    }
}
