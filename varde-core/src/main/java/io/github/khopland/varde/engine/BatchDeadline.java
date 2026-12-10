package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Monotonic deadline for a running handler or batch: starts at {@code initial} from claim start
 * and can only move later via {@link #extend(Duration)} until {@link #pass()} marks it expired.
 */
final class BatchDeadline {

    static final Duration MAX_EXTENSION = Duration.ofDays(365);

    private final Duration initial;
    private final InstantSource clock;
    private final LongSupplier nanoTime;
    private long at;
    private boolean extended;
    private boolean passed;

    BatchDeadline(Duration initial, InstantSource clock) {
        this(initial, clock, System::nanoTime);
    }

    BatchDeadline(Duration initial, InstantSource clock, LongSupplier nanoTime) {
        this.initial = Objects.requireNonNull(initial, "initial");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.nanoTime = nanoTime;
        this.at = nanoTime.getAsLong() + initial.toNanos();
    }

    synchronized long remainingNanos() {
        return at - nanoTime.getAsLong();
    }

    synchronized Instant instant() {
        return clock.instant().plusNanos(at - nanoTime.getAsLong());
    }

    synchronized Instant extend(Duration atLeast) {
        Objects.requireNonNull(atLeast, "atLeast");
        if (atLeast.isNegative() || atLeast.compareTo(MAX_EXTENSION) > 0) {
            throw new IllegalArgumentException(
                "Deadline extension must be between 0 and " + MAX_EXTENSION.toDays() + " days, not " + atLeast);
        }
        long now = nanoTime.getAsLong();
        long wanted = now + atLeast.toNanos();
        if (!passed && wanted - at > 0) {
            at = wanted;
            extended = true;
        }
        return clock.instant().plusNanos(at - now);
    }

    synchronized boolean extended() {
        return extended;
    }

    /** Marks the deadline passed if due; returns false if extended in the meantime. */
    synchronized boolean pass() {
        if (at - nanoTime.getAsLong() > 0) {
            return false;
        }
        passed = true;
        return true;
    }

    synchronized boolean isPassed() {
        return passed;
    }

    synchronized String exceededMessage() {
        return "Batch deadline of " + initial + (extended ? " (extended to " + instant() + ")" : "") + " exceeded";
    }
}
