package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Handler outcome for a task.
 */
public sealed interface Decision permits Decision.Success, Decision.Filtered, Decision.Retry, Decision.DeadLetter, Decision.Later, Decision.WaitFor, Decision.Suspend, Decision.Cancelled {

    Success SUCCESS = new Success(null);
    Cancelled CANCELLED = new Cancelled();

    static Decision success() {
        return SUCCESS;
    }

    /**
     * Completes the task with an optional human-readable detail stored in the outcome log when
     * succeeded outcomes are retained. Keep personal data out of {@code detail}.
     */
    static Decision success(@Nullable String detail) {
        return detail == null ? SUCCESS : new Success(detail);
    }

    /**
     * Stages a follow-up task on {@code topic} reusing the current {@link TopicScope} task's
     * identifier and returns {@link #success()}.
     */
    static <T> Decision next(TopicRef<T> topic, @Nullable T payload) {
        TopicScope.requireCurrent().sameKey(topic, payload);
        return SUCCESS;
    }

    /**
     * Stages a follow-up task on {@code topic} with {@code identifier} on the current
     * {@link TopicScope} task and returns {@link #success()}.
     */
    static <T> Decision next(TopicRef<T> topic, String identifier, @Nullable T payload) {
        TopicScope.requireCurrent().push(topic, identifier, payload);
        return SUCCESS;
    }

    /**
     * Stages a key-only follow-up task on {@code topic} reusing the current {@link TopicScope}
     * task's identifier and returns {@link #success()}.
     */
    static Decision next(TopicRef<Void> topic) {
        TopicScope.requireCurrent().sameKey(topic);
        return SUCCESS;
    }

    /**
     * Stages a key-only follow-up task on {@code topic} with {@code identifier} on the current
     * {@link TopicScope} task and returns {@link #success()}.
     */
    static Decision next(TopicRef<Void> topic, String identifier) {
        TopicScope.requireCurrent().push(topic, identifier);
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
     * outcome log, so keep personal data out of it.
     */
    static Decision filtered(String reason) {
        return new Filtered(reason);
    }

    static Decision retry(Throwable cause) {
        return new Retry(cause, null, true);
    }

    static Decision retryAfter(Duration delay, Throwable cause) {
        return new Retry(cause, Objects.requireNonNull(delay, "delay"), true);
    }

    /** Retries without consuming a counted attempt, using the topic's configured backoff policy. */
    static Decision retryUncounted(Throwable cause) {
        return new Retry(cause, null, false);
    }

    static Decision retryUncounted(Duration delay, Throwable cause) {
        return new Retry(cause, Objects.requireNonNull(delay, "delay"), false);
    }

    static Decision deadLetter(Throwable cause) {
        return new DeadLetter(cause);
    }

    /** {@link #deadLetter(Throwable)} for a reason without an exception. It is stored as plain text, so keep personal data out of it. */
    static Decision deadLetter(String reason) {
        return new DeadLetter(new IllegalStateException(Objects.requireNonNull(reason, "reason")));
    }

    static Decision later(Duration delay) {
        return new Later(delay);
    }

    /**
     * Puts the task aside until someone {@link Varde#signal signals} it, or until {@code timeout} has passed. Then it runs again,
     * from the start, and {@link Task#signal} tells which of the two it was. Nothing runs in the meantime, on any node, so a task
     * can wait for months.
     *
     * <p>If the signal has come since this attempt began, the task runs again at once. If this attempt had seen the signal
     * already, the task waits for the next one of that name. So call {@link Task#signal} first: if the task had got the signal
     * before this attempt began and the handler has not looked at it, the task runs again at once, and the attempt fails if that
     * happens twice in a row.
     *
     * <p>It does not count as a failure. Like {@link #later}, it holds back later tasks of the same key on a
     * {@link Ordering#SINGULAR} topic.
     *
     * @param signal one of the task's own topic, which must be {@link TopicOptions.Builder#replaceable(boolean) replaceable}
     * @param timeout more than zero
     */
    static Decision waitFor(SignalRef<?> signal, Duration timeout) {
        return new WaitFor(signal, timeout);
    }

    /**
     * Parks the task in {@link QueueState#SUSPENDED} state without retrying or consuming
     * failure budget. Suspended tasks stay idle until released via {@link TaskAdmin#resume}
     * or cancelled, and do not block {@link Ordering#SINGULAR} lanes.
     */
    static Decision suspend() {
        return new Suspend(null);
    }

    /** Parks the task in {@link QueueState#SUSPENDED} state with an optional reason. */
    static Decision suspend(@Nullable String reason) {
        return new Suspend(reason);
    }

    /**
     * Merges two decisions by severity
     * ({@code DeadLetter > Cancelled > Retry > Suspend > WaitFor > Later > Filtered > Success}),
     * always preserving the winning decision's {@code cause} or {@code detail}.
     */
    static Decision merge(Decision left, Decision right) {
        boolean addsDetail = left instanceof Success(var none) && none == null && right instanceof Success;
        return severity(right) > severity(left) || addsDetail ? right : left;
    }

    private static int severity(Decision d) {
        return switch (d) {
            case Success _ -> 0;
            case Filtered _ -> 1;
            case Later _ -> 2;
            case WaitFor _ -> 3;
            case Suspend _ -> 4;
            case Retry _ -> 5;
            case Cancelled _ -> 6;
            case DeadLetter _ -> 7;
        };
    }

    record Success(@Nullable String detail) implements Decision {
        public Success() {
            this(null);
        }
    }

    record Cancelled() implements Decision {}

    record Filtered(String reason) implements Decision {
        public Filtered {
            Objects.requireNonNull(reason, "reason");
        }
    }

    record Retry(Throwable cause, @Nullable Duration retryAfter, boolean counted) implements Decision {
        public Retry {
            Objects.requireNonNull(cause, "cause");
            if (retryAfter != null) {
                Checks.notNegative(retryAfter, "retryAfter");
            }
        }
    }

    record DeadLetter(Throwable cause) implements Decision {
        public DeadLetter {
            Objects.requireNonNull(cause, "cause");
        }
    }

    record Later(Duration delay) implements Decision {
        public Later {
            Checks.notNegative(delay, "delay");
        }
    }

    record WaitFor(SignalRef<?> signal, Duration timeout) implements Decision {
        public WaitFor {
            Objects.requireNonNull(signal, "signal");
            if (!Checks.notNegative(timeout, "timeout").isPositive()) {
                throw new IllegalArgumentException("timeout must be more than zero");
            }
        }
    }

    record Suspend(@Nullable String reason) implements Decision {}
}
