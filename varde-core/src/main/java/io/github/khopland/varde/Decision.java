package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Handler outcome for a task.
 */
public sealed interface Decision permits Decision.Success, Decision.Retry, Decision.DeadLetter, Decision.Later, Decision.Cancelled {

    Success SUCCESS = new Success();
    Cancelled CANCELLED = new Cancelled();

    static Decision success() {
        return SUCCESS;
    }

    static Decision cancelled() {
        return CANCELLED;
    }

    static Decision retry(Throwable cause) {
        return new Retry(Objects.requireNonNull(cause, "cause"), null, true);
    }

    static Decision retryAfter(Duration delay, Throwable cause) {
        Objects.requireNonNull(delay, "delay");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must be >= 0");
        }
        return new Retry(Objects.requireNonNull(cause, "cause"), delay, true);
    }

    static Decision retryUncounted(Duration delay, Throwable cause) {
        Objects.requireNonNull(delay, "delay");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must be >= 0");
        }
        return new Retry(Objects.requireNonNull(cause, "cause"), delay, false);
    }

    static Decision deadLetter(Throwable cause) {
        return new DeadLetter(Objects.requireNonNull(cause, "cause"));
    }

    static Decision later(Duration delay) {
        Objects.requireNonNull(delay, "delay");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must be >= 0");
        }
        return new Later(delay);
    }

    /**
     * Merges two decisions by severity ({@code DeadLetter > Retry > Later > Success}),
     * always preserving the winning decision's {@code cause}.
     */
    static Decision merge(Decision left, Decision right) {
        Objects.requireNonNull(left, "left");
        Objects.requireNonNull(right, "right");
        return severity(right) > severity(left) ? right : left;
    }

    private static int severity(Decision d) {
        return switch (d) {
            case Success _ -> 0;
            case Later _ -> 1;
            case Retry _ -> 2;
            case Cancelled _ -> 3;
            case DeadLetter _ -> 4;
        };
    }

    record Success() implements Decision {}

    record Cancelled() implements Decision {}

    record Retry(Throwable cause, @Nullable Duration retryAfter, boolean counted) implements Decision {
        public Retry {
            Objects.requireNonNull(cause, "cause");
        }
    }

    record DeadLetter(Throwable cause) implements Decision {
        public DeadLetter {
            Objects.requireNonNull(cause, "cause");
        }
    }

    record Later(Duration delay) implements Decision {
        public Later {
            Objects.requireNonNull(delay, "delay");
        }
    }
}
