package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Handler outcome for a task.
 */
public sealed interface Decision permits Decision.Success, Decision.Filtered, Decision.Retry, Decision.DeadLetter, Decision.Later, Decision.Cancelled {

    Success SUCCESS = new Success();
    Cancelled CANCELLED = new Cancelled();

    static Decision success() {
        return SUCCESS;
    }

    /**
     * Stages a follow-up task on {@code topic} reusing the current {@link TopicScope} task's
     * identifier and returns {@link #success()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    static <T> Decision next(Topic<T> topic, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic").sameKey(payload);
        return SUCCESS;
    }

    /**
     * Stages a follow-up task on {@code topic} with {@code identifier} on the current
     * {@link TopicScope} task and returns {@link #success()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    static <T> Decision next(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic").from(TopicScope.requireCurrent()).push(identifier, payload);
        return SUCCESS;
    }

    /**
     * Stages a key-only follow-up task on {@code topic} reusing the current {@link TopicScope}
     * task's identifier and returns {@link #success()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    static Decision next(Topic<Void> topic) {
        Objects.requireNonNull(topic, "topic").sameKey();
        return SUCCESS;
    }

    /**
     * Stages a key-only follow-up task on {@code topic} with {@code identifier} on the current
     * {@link TopicScope} task and returns {@link #success()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    static Decision next(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic").from(TopicScope.requireCurrent()).push(identifier);
        return SUCCESS;
    }

    static Decision cancelled() {
        return CANCELLED;
    }

    /**
     * Finishes the task without doing its work, because it turned out not to apply. It is recorded
     * as outcome {@code FILTERED} with the reason, is never retried, and its
     * {@link Task#onCommit commit hooks} do not run. The reason is stored as plain text in the
     * outcome log, also under varde-crypto, so keep personal data out of it.
     */
    static Decision filtered(String reason) {
        return new Filtered(Objects.requireNonNull(reason, "reason"));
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

    /** Retries without consuming a counted attempt, using the topic's configured backoff policy. */
    static Decision retryUncounted(Throwable cause) {
        return new Retry(Objects.requireNonNull(cause, "cause"), null, false);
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
     * Merges two decisions by severity
     * ({@code DeadLetter > Cancelled > Retry > Later > Filtered > Success}),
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
            case Filtered _ -> 1;
            case Later _ -> 2;
            case Retry _ -> 3;
            case Cancelled _ -> 4;
            case DeadLetter _ -> 5;
        };
    }

    record Success() implements Decision {}

    record Cancelled() implements Decision {}

    record Filtered(String reason) implements Decision {
        public Filtered {
            Objects.requireNonNull(reason, "reason");
        }
    }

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
