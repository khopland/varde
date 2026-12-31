package io.github.khopland.varde;

import java.time.Duration;
import java.util.ArrayList;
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
 */
public final class RetryPolicy {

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

    /** The longest that can be stored. Shorter ones stay as they are, since nodes compare them with what is stored. */
    private static final Duration LONGEST = Duration.ofMillis(Long.MAX_VALUE);

    private final Duration initialDelay;
    private final double multiplier;
    private final Duration maxDelay;
    private final double jitter;
    private final int maxAttempts;
    private final @Nullable Duration budget;
    private final List<Predicate<? super Throwable>> notCounting;
    private final List<Predicate<? super Throwable>> deadLetter;

    RetryPolicy(
        Duration initialDelay,
        double multiplier,
        Duration maxDelay,
        double jitter,
        int maxAttempts,
        @Nullable Duration budget,
        List<Predicate<? super Throwable>> notCounting,
        List<Predicate<? super Throwable>> deadLetter
    ) {
        this.initialDelay = storable(initialDelay, "initialDelay");
        this.maxDelay = storable(maxDelay, "maxDelay");
        if (!Double.isFinite(multiplier) || multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be finite and >= 1.0");
        }
        if (this.maxDelay.compareTo(this.initialDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= initialDelay");
        }
        if (!Double.isFinite(jitter) || jitter < 0.0 || jitter > 1.0) {
            throw new IllegalArgumentException("jitter must be finite and in [0.0, 1.0]");
        }
        Checks.atLeast(1, maxAttempts, "maxAttempts");
        this.multiplier = multiplier;
        this.jitter = jitter;
        this.maxAttempts = maxAttempts;
        this.budget = budget == null ? null : storable(budget, "budget");
        this.notCounting = List.copyOf(notCounting);
        this.deadLetter = List.copyOf(deadLetter);
    }

    private static Duration storable(Duration value, String name) {
        Checks.notNegative(value, name);
        return value.compareTo(LONGEST) > 0 ? LONGEST : value;
    }

    RetryPolicy(
        Duration initialDelay, double multiplier, Duration maxDelay, double jitter, int maxAttempts, @Nullable Duration budget
    ) {
        this(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, List.of(), List.of());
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

    /** How long to keep retrying after the first counted failure, or {@code null} for no time limit. */
    public @Nullable Duration budget() {
        return budget;
    }

    /** The rules of {@link #notCounting(Class[])} and {@link #notCountingWhen}. */
    public List<Predicate<? super Throwable>> notCounting() {
        return notCounting;
    }

    /** The rules of {@link #deadLetterAt} and {@link #deadLetterWhen}. */
    public List<Predicate<? super Throwable>> deadLetter() {
        return deadLetter;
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

    /** Returns a builder starting from {@link #standard()} defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns a builder pre-filled with this policy's values. */
    public Builder toBuilder() {
        Builder b = new Builder()
            .initialDelay(initialDelay)
            .multiplier(multiplier)
            .maxDelay(maxDelay)
            .jitter(jitter)
            .maxAttempts(maxAttempts)
            .budget(budget);
        b.notCounting.addAll(notCounting);
        b.deadLetter.addAll(deadLetter);
        return b;
    }

    /** True when neither an attempt limit nor a time budget caps retries. */
    public boolean isForever() {
        return maxAttempts == FOREVER && budget == null;
    }

    /**
     * Gives up after {@code maxAttempts} counted failures (clearing any time budget).
     * Repeated node crashes without cursor/{@code task.once} progress are still capped at 100 lease requeues even when
     * {@code maxAttempts} is larger.
     */
    public RetryPolicy attempts(int maxAttempts) {
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, null, notCounting, deadLetter);
    }

    /**
     * Keeps retrying for {@code budget} after the first counted failure, then dead-letters.
     * Repeated node crashes without cursor/{@code task.once} progress are still capped at 100 lease requeues.
     */
    public RetryPolicy giveUpAfter(Duration budget) {
        Checks.positive(budget, "budget");
        return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, FOREVER, budget, notCounting, deadLetter);
    }

    /**
     * Retries forever at the capped backoff until the task succeeds (or hits a dead-letter rule).
     * Repeated node crashes without cursor/{@code task.once} progress are still capped at 100 lease requeues.
     */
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
        } catch (Throwable e) {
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

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof RetryPolicy other
            && Double.compare(multiplier, other.multiplier) == 0
            && Double.compare(jitter, other.jitter) == 0
            && maxAttempts == other.maxAttempts
            && initialDelay.equals(other.initialDelay)
            && maxDelay.equals(other.maxDelay)
            && Objects.equals(budget, other.budget)
            && notCounting.equals(other.notCounting)
            && deadLetter.equals(other.deadLetter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
    }

    @Override
    public String toString() {
        return "RetryPolicy["
            + "initialDelay=" + initialDelay
            + ", multiplier=" + multiplier
            + ", maxDelay=" + maxDelay
            + ", jitter=" + jitter
            + ", maxAttempts=" + maxAttempts
            + ", budget=" + budget
            + ", notCounting=" + notCounting
            + ", deadLetter=" + deadLetter
            + ']';
    }

    /** Builder for {@link RetryPolicy}, starting from {@link RetryPolicy#standard()} defaults. */
    public static final class Builder {
        private Duration initialDelay = Duration.ofSeconds(1);
        private double multiplier = 2.0;
        private Duration maxDelay = Duration.ofMinutes(5);
        private double jitter = 0.2;
        private int maxAttempts = 5;
        private @Nullable Duration budget;
        private final List<Predicate<? super Throwable>> notCounting = new ArrayList<>();
        private final List<Predicate<? super Throwable>> deadLetter = new ArrayList<>();

        private Builder() {}

        public Builder initialDelay(Duration initialDelay) {
            this.initialDelay = Objects.requireNonNull(initialDelay, "initialDelay");
            return this;
        }

        public Builder multiplier(double multiplier) {
            this.multiplier = multiplier;
            return this;
        }

        public Builder maxDelay(Duration maxDelay) {
            this.maxDelay = Objects.requireNonNull(maxDelay, "maxDelay");
            return this;
        }

        public Builder jitter(double jitter) {
            this.jitter = jitter;
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder budget(@Nullable Duration budget) {
            this.budget = budget;
            return this;
        }

        /**
         * Keeps retrying for {@code budget} after the first counted failure with no attempt cap (matching
         * {@link RetryPolicy#giveUpAfter(Duration)}).
         */
        public Builder giveUpAfter(Duration budget) {
            Checks.positive(budget, "budget");
            this.maxAttempts = FOREVER;
            this.budget = budget;
            return this;
        }

        /**
         * Retries forever at the capped backoff until the task succeeds or hits a dead-letter rule (matching
         * {@link RetryPolicy#forever()}).
         */
        public Builder forever() {
            this.maxAttempts = FOREVER;
            this.budget = null;
            return this;
        }

        @SafeVarargs
        @SuppressWarnings("varargs")
        public final Builder deadLetterAt(Class<? extends Throwable>... types) {
            Arrays.stream(types).map(InstanceOf::new).forEach(deadLetter::add);
            return this;
        }

        public Builder deadLetterWhen(Predicate<? super Throwable> test) {
            deadLetter.add(Objects.requireNonNull(test, "test"));
            return this;
        }

        @SafeVarargs
        @SuppressWarnings("varargs")
        public final Builder notCounting(Class<? extends Throwable>... types) {
            Arrays.stream(types).map(InstanceOf::new).forEach(notCounting::add);
            return this;
        }

        public Builder notCountingWhen(Predicate<? super Throwable> test) {
            notCounting.add(Objects.requireNonNull(test, "test"));
            return this;
        }

        public RetryPolicy build() {
            return new RetryPolicy(initialDelay, multiplier, maxDelay, jitter, maxAttempts, budget, notCounting, deadLetter);
        }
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
