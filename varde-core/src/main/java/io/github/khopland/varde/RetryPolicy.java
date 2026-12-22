package io.github.khopland.varde;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Exponential backoff, limits on attempts or time, and the exceptions they don't apply to.
 *
 * @param budget how long to keep retrying after the first counted failure, or {@code null} for no time limit
 * @param notCounting the rules of {@link #notCounting(Class[])} and {@link #notCountingWhen}
 * @param deadLetter the rules of {@link #deadLetterAt} and {@link #deadLetterWhen}
 */
public record RetryPolicy(
    Duration initialDelay,
    double multiplier,
    Duration maxDelay,
    double jitter,
    int maxAttempts,
    @Nullable Duration budget,
    List<Predicate<? super Throwable>> notCounting,
    List<Predicate<? super Throwable>> deadLetter
) {

    private static final Logger log = LoggerFactory.getLogger(RetryPolicy.class);

    /** Marker for a retry policy with no fixed attempt limit (used by {@link #forever()} and time budgets). */
    public static final int FOREVER = Integer.MAX_VALUE;

    /** What a handler failure counts as. */
    public enum FailureKind {
        /** Uses up a counted retry attempt and backs off per policy. */
        COUNTED,
        /** Retries with backoff without consuming a retry attempt or starting the retry budget clock. */
        NOT_COUNTED,
        /** Makes the task a dead letter without further retries. */
        DEAD_LETTER
    }

    public RetryPolicy {
        Checks.notNegative(initialDelay, "initialDelay");
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= initialDelay");
        }
        if (!Double.isFinite(jitter) || jitter < 0.0 || jitter > 1.0) {
            throw new IllegalArgumentException("jitter must be finite and in [0.0, 1.0]");
        }
        Checks.atLeast(1, maxAttempts, "maxAttempts");
        if (budget != null) {
            Checks.notNegative(budget, "budget");
        }
        notCounting = List.copyOf(notCounting);
        deadLetter = List.copyOf(deadLetter);
    }

    public RetryPolicy(
        Duration initialDelay, double multiplier, Duration maxDelay, double jitter, int maxAttempts, @Nullable Duration budget
    ) {
        this(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, List.of(), List.of());
    }

    /** 1 s doubling to 5 min, 20% jitter, 5 attempts. */
    public static RetryPolicy standard() {
        return new RetryPolicy(Duration.ofSeconds(1), 2.0, Duration.ofMinutes(5), 0.2, 5, null);
    }

    /** Exponential backoff doubling from {@code initialDelay} to {@code maxDelay} with 20% jitter and a 7-day budget. */
    public static RetryPolicy exponential(Duration initialDelay, Duration maxDelay) {
        return new RetryPolicy(initialDelay, 2.0, maxDelay, 0.2, FOREVER, Duration.ofDays(7));
    }

    /** Dead-letters a task on its first counted failure. */
    public static RetryPolicy none() {
        return new RetryPolicy(Duration.ZERO, 1.0, Duration.ZERO, 0.0, 1, null);
    }

    /** True when neither an attempt limit nor a time budget caps retries. */
    public boolean isForever() {
        return maxAttempts == FOREVER && budget == null;
    }

    /** Gives up after {@code maxAttempts} counted failures (clearing any time budget). */
    public RetryPolicy attempts(int maxAttempts) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, null, notCounting, deadLetter);
    }

    /** Keeps retrying for {@code budget} after the first counted failure, then dead-letters. */
    public RetryPolicy giveUpAfter(Duration budget) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, FOREVER, Checks.positive(budget, "budget"),
            notCounting, deadLetter);
    }

    /** Retries forever at the capped backoff until the task succeeds (or hits a dead-letter rule). */
    public RetryPolicy forever() {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, FOREVER, null, notCounting, deadLetter);
    }

    public RetryPolicy withMultiplier(double multiplier) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
    }

    public RetryPolicy withJitter(double jitter) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
    }

    public RetryPolicy withBackoff(Duration initialDelay, Duration maxDelay) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
    }

    /**
     * Failures caused by any of these types (anywhere in the cause chain) dead-letter immediately.
     * Checked before {@link #notCounting} rules.
     */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final RetryPolicy deadLetterAt(Class<? extends Throwable>... types) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            notCounting, append(deadLetter, Arrays.stream(types).map(InstanceOf::new)));
    }

    /**
     * Failures with an exception anywhere in the cause chain matching {@code test} dead-letter immediately.
     * Checked before {@link #notCountingWhen} rules. A predicate that throws is treated as not matching.
     */
    public RetryPolicy deadLetterWhen(Predicate<? super Throwable> test) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            notCounting, append(deadLetter, Stream.of(test)));
    }

    /**
     * Failures caused by any of these types (anywhere in the cause chain) retry with backoff without
     * consuming a counted attempt or dead-lettering.
     */
    @SafeVarargs
    @SuppressWarnings("varargs")
    public final RetryPolicy notCounting(Class<? extends Throwable>... types) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            append(notCounting, Arrays.stream(types).map(InstanceOf::new)), deadLetter);
    }

    /**
     * Failures with an exception anywhere in the cause chain matching {@code test} retry with backoff
     * without consuming a counted attempt. A predicate that throws is treated as not matching.
     */
    public RetryPolicy notCountingWhen(Predicate<? super Throwable> test) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            append(notCounting, Stream.of(test)), deadLetter);
    }

    /** Classifies {@code cause} by walking its cause chain against dead-letter and uncounted rules. */
    public FailureKind classify(@Nullable Throwable cause) {
        if (matches(cause, deadLetter)) {
            return FailureKind.DEAD_LETTER;
        }
        return matches(cause, notCounting) ? FailureKind.NOT_COUNTED : FailureKind.COUNTED;
    }

    private static boolean matches(@Nullable Throwable cause, List<Predicate<? super Throwable>> tests) {
        if (cause == null || tests.isEmpty()) {
            return false;
        }
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Throwable current = cause; current != null && seen.add(current); current = current.getCause()) {
            Throwable exception = current;
            if (tests.stream().anyMatch(test -> passes(test, exception))) {
                return true;
            }
        }
        return false;
    }

    private static boolean passes(Predicate<? super Throwable> test, Throwable exception) {
        try {
            return test.test(exception);
        } catch (RuntimeException | LinkageError | StackOverflowError e) {
            log.warn("RetryPolicy classification predicate threw on {}; treating as non-match",
                exception.getClass().getName(), e);
            return false;
        }
    }

    private static List<Predicate<? super Throwable>> append(
        List<Predicate<? super Throwable>> rules, Stream<? extends Predicate<? super Throwable>> more
    ) {
        return Stream.concat(rules.stream(), more).toList();
    }

    private record InstanceOf(Class<? extends Throwable> type) implements Predicate<Throwable> {
        private InstanceOf {
            Objects.requireNonNull(type, "type");
        }

        @Override
        public boolean test(Throwable exception) {
            return type.isInstance(exception);
        }

        @Override
        public String toString() {
            return type.getName();
        }
    }
}
