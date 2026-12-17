package io.github.khopland.varde;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Exponential backoff, dead-letter, and exception classification policy.
 *
 * <p>Backoff and attempt/time-budget limits are evaluated in Java ({@code TaskCompleter}).
 * Exception classification ({@link #deadLetterAt}, {@link #deadLetterWhen}, {@link #notCounting},
 * {@link #notCountingWhen}) runs in the JVM before reporting failures, walking the full cause chain
 * with cycle protection.
 */
public final class RetryPolicy {

    private static final Logger log = LoggerFactory.getLogger(RetryPolicy.class);

    /** Marker for a retry policy with no fixed attempt limit (used by {@link #forever()} and time budgets). */
    public static final int FOREVER = Integer.MAX_VALUE;

    /** Classification of a handler failure before delegating backoff/dead-lettering to Postgres. */
    public enum FailureKind {
        /** Uses up a counted retry attempt and backs off per policy. */
        COUNTED,
        /** Retries with backoff without consuming a retry attempt or starting the retry budget clock. */
        NOT_COUNTED,
        /** Moves the task directly to {@code varde.dead_letter} without further retries. */
        DEAD_LETTER
    }

    private final Duration initialDelay;
    private final double multiplier;
    private final Duration maxDelay;
    private final double jitter;
    private final int maxAttempts;
    private final @Nullable Duration budget;
    private final List<Predicate<? super Throwable>> notCounting;
    private final List<Predicate<? super Throwable>> deadLetter;

    public RetryPolicy(
        Duration initialDelay,
        double multiplier,
        Duration maxDelay,
        double jitter,
        int maxAttempts,
        @Nullable Duration budget
    ) {
        this(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, List.of(), List.of());
    }

    private RetryPolicy(
        Duration initialDelay,
        double multiplier,
        Duration maxDelay,
        double jitter,
        int maxAttempts,
        @Nullable Duration budget,
        List<Predicate<? super Throwable>> notCounting,
        List<Predicate<? super Throwable>> deadLetter
    ) {
        Objects.requireNonNull(initialDelay, "initialDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        List<Predicate<? super Throwable>> copiedNotCounting = List.copyOf(notCounting);
        List<Predicate<? super Throwable>> copiedDeadLetter = List.copyOf(deadLetter);
        if (initialDelay.isNegative()) {
            throw new IllegalArgumentException("initialDelay must be >= 0");
        }
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= initialDelay");
        }
        if (!Double.isFinite(jitter) || jitter < 0.0 || jitter > 1.0) {
            throw new IllegalArgumentException("jitter must be finite and in [0.0, 1.0]");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        if (budget != null && budget.isNegative()) {
            throw new IllegalArgumentException("budget must be >= 0");
        }
        this.initialDelay = initialDelay;
        this.multiplier = multiplier;
        this.maxDelay = maxDelay;
        this.jitter = jitter;
        this.maxAttempts = maxAttempts;
        this.budget = budget;
        this.notCounting = copiedNotCounting;
        this.deadLetter = copiedDeadLetter;
    }

    /** 1 s doubling to 5 min, 20% jitter, 5 attempts. */
    public static RetryPolicy standard() {
        return new RetryPolicy(
            Duration.ofSeconds(1),
            2.0,
            Duration.ofMinutes(5),
            0.2,
            5,
            null
        );
    }

    /** Exponential backoff doubling from {@code initialDelay} to {@code maxDelay} with 20% jitter and a 7-day budget. */
    public static RetryPolicy exponential(Duration initialDelay, Duration maxDelay) {
        return new RetryPolicy(initialDelay, 2.0, maxDelay, 0.2, FOREVER, Duration.ofDays(7));
    }

    /** Dead-letters a task on its first counted failure. */
    public static RetryPolicy none() {
        return new RetryPolicy(Duration.ZERO, 1.0, Duration.ZERO, 0.0, 1, null);
    }

    public Duration initialDelay() {
        return initialDelay;
    }

    public double multiplier() {
        return multiplier;
    }

    public Duration maxDelay() {
        return maxDelay;
    }

    public double jitter() {
        return jitter;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    public @Nullable Duration budget() {
        return budget;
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
        Objects.requireNonNull(budget, "budget");
        if (budget.isZero() || budget.isNegative()) {
            throw new IllegalArgumentException("budget must be > 0");
        }
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, FOREVER, budget, notCounting, deadLetter);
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
    public final RetryPolicy deadLetterAt(Class<? extends Throwable>... types) {
        Objects.requireNonNull(types, "types");
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            notCounting, append(deadLetter, instancesOf(types)));
    }

    /**
     * Failures with an exception anywhere in the cause chain matching {@code test} dead-letter immediately.
     * Checked before {@link #notCountingWhen} rules. A predicate that throws is treated as not matching.
     */
    public RetryPolicy deadLetterWhen(Predicate<? super Throwable> test) {
        Objects.requireNonNull(test, "test");
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            notCounting, append(deadLetter, List.of(test)));
    }

    /**
     * Failures caused by any of these types (anywhere in the cause chain) retry with backoff without
     * consuming a counted attempt or dead-lettering.
     */
    @SafeVarargs
    public final RetryPolicy notCounting(Class<? extends Throwable>... types) {
        Objects.requireNonNull(types, "types");
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            append(notCounting, instancesOf(types)), deadLetter);
    }

    /**
     * Failures with an exception anywhere in the cause chain matching {@code test} retry with backoff
     * without consuming a counted attempt. A predicate that throws is treated as not matching.
     */
    public RetryPolicy notCountingWhen(Predicate<? super Throwable> test) {
        Objects.requireNonNull(test, "test");
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget,
            append(notCounting, List.of(test)), deadLetter);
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
            for (Predicate<? super Throwable> test : tests) {
                if (passes(test, current)) {
                    return true;
                }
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

    @SafeVarargs
    private static List<Predicate<? super Throwable>> instancesOf(Class<? extends Throwable>... types) {
        List<Predicate<? super Throwable>> tests = new ArrayList<>(types.length);
        for (Class<? extends Throwable> type : types) {
            tests.add(new InstanceOf(Objects.requireNonNull(type, "type")));
        }
        return tests;
    }

    private static List<Predicate<? super Throwable>> append(
        List<Predicate<? super Throwable>> base,
        List<Predicate<? super Throwable>> extra
    ) {
        List<Predicate<? super Throwable>> combined = new ArrayList<>(base.size() + extra.size());
        combined.addAll(base);
        combined.addAll(extra);
        return combined;
    }

    private record InstanceOf(Class<? extends Throwable> type) implements Predicate<Throwable> {
        @Override
        public boolean test(Throwable exception) {
            return type.isInstance(exception);
        }

        @Override
        public String toString() {
            return type.getName();
        }
    }

    @Override
    public boolean equals(@Nullable Object other) {
        return other instanceof RetryPolicy that
            && initialDelay.equals(that.initialDelay)
            && Double.compare(multiplier, that.multiplier) == 0
            && maxDelay.equals(that.maxDelay)
            && Double.compare(jitter, that.jitter) == 0
            && maxAttempts == that.maxAttempts
            && Objects.equals(budget, that.budget)
            && notCounting.equals(that.notCounting)
            && deadLetter.equals(that.deadLetter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
    }

    @Override
    public String toString() {
        return "RetryPolicy[initialDelay=" + initialDelay + ", multiplier=" + multiplier
            + ", maxDelay=" + maxDelay + ", jitter=" + jitter + ", maxAttempts=" + maxAttempts
            + ", budget=" + budget + ", notCounting=" + notCounting + ", deadLetter=" + deadLetter + "]";
    }
}
