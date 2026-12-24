package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Objects;
import java.util.function.LongSupplier;
import io.github.khopland.varde.TaskTimeoutException;
import org.jspecify.annotations.Nullable;

/**
 * Monotonic deadline for a running handler or batch: starts at {@code initial} from claim start
 * and can only move later via {@link #extend(Duration)} until {@link #pass()} marks it expired. An execution timeout
 * caps it: it starts no later than that, and no extension moves it past.
 */
final class BatchDeadline {

    static final Duration MAX_EXTENSION = Duration.ofDays(365);

    private final Duration initial;
    private final @Nullable Duration timeout;
    private final InstantSource clock;
    private final LongSupplier nanoTime;
    /** When the execution timeout passes, if there is one. */
    private final long hardAt;
    private long at;
    private boolean extended;
    private boolean passed;

    BatchDeadline(Duration initial, InstantSource clock) {
        this(initial, null, clock, System::nanoTime);
    }

    BatchDeadline(Duration initial, @Nullable Duration timeout, InstantSource clock) {
        this(initial, timeout, clock, System::nanoTime);
    }

    BatchDeadline(Duration initial, @Nullable Duration timeout, InstantSource clock, LongSupplier nanoTime) {
        this.initial = Objects.requireNonNull(initial, "initial");
        this.timeout = timeout;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.nanoTime = nanoTime;
        long now = nanoTime.getAsLong();
        this.at = now + initial.toNanos();
        this.hardAt = timeout != null ? now + Math.min(timeout.toNanos(), MAX_EXTENSION.toNanos()) : 0;
        if (timeout != null && at - hardAt > 0) {
            at = hardAt;
        }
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
        if (timeout != null && wanted - hardAt > 0) {
            wanted = hardAt;
        }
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

    /** Whether the execution timeout, rather than the batch deadline, is what passed or passes first. */
    synchronized boolean isTimeout() {
        return timeout != null && at == hardAt;
    }

    synchronized String exceededMessage() {
        return isTimeout() ? "Execution timeout of " + timeout + " exceeded"
            : "Batch deadline of " + initial + (extended ? " (extended to " + instant() + ")" : "") + " exceeded";
    }

    /** What the handler failed with, once this has passed. */
    synchronized TaskTimeoutException exceeded(@Nullable Throwable cause) {
        boolean hard = isTimeout();
        return new TaskTimeoutException(exceededMessage(), hard ? Objects.requireNonNull(timeout) : initial, hard, cause);
    }
}
