package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How long a topic keeps finished tasks, per outcome, and optionally how long it keeps dead letters.
 *
 * <p>A finished task's outcome row (and the payload body it points to, for replay) is kept for the
 * retention of its outcome. Dead letters are kept until revived or discarded unless
 * {@link #deadLetters()} is set, in which case housekeeping deletes them that long after they died.
 *
 * <pre>{@code
 * TopicOptions.builder()
 *     .retention(Retention.defaults()
 *         .withSucceeded(Duration.ofDays(3))
 *         .withDiscarded(Duration.ofDays(30))
 *         .withDeadLetters(Duration.ofDays(90)))
 * }</pre>
 *
 * <p>Retention is whole days, at least one. Finished tasks live in daily partitions shared by every
 * topic. A partition is dropped once it is older than the longest outcome retention of any topic;
 * rows with a shorter retention are deleted row by row before that. Row deletes cost far more than
 * partition drops, so keep the high-volume outcome (usually {@code succeeded}) at the longest
 * retention, or accept that cost.
 *
 * @param succeeded how long {@link Decision#success()} outcomes are kept (default {@link Duration#ZERO}: not recorded)
 * @param filtered how long {@link Decision#filtered} outcomes are kept (default 7 days)
 * @param cancelled how long cancelled tasks are kept (default 7 days)
 * @param expired how long tasks whose TTL ran out before they ran are kept (default 7 days)
 * @param discarded how long dead letters discarded by an operator are kept as outcomes (default 7 days)
 * @param deadLetters how long dead letters are kept before housekeeping deletes them, or null (the
 *        default) to keep them until revived or discarded
 */
public record Retention(
    Duration succeeded,
    Duration filtered,
    Duration cancelled,
    Duration expired,
    Duration discarded,
    @Nullable Duration deadLetters
) {

    private static final Duration DEFAULT_OUTCOME = Duration.ofDays(7);

    private static final Retention DEFAULTS = new Retention(
        Duration.ZERO, DEFAULT_OUTCOME, DEFAULT_OUTCOME, DEFAULT_OUTCOME, DEFAULT_OUTCOME, null);

    private static final Retention NONE = new Retention(
        Duration.ZERO, Duration.ZERO, Duration.ZERO, Duration.ZERO, Duration.ZERO, null);

    public Retention {
        requireOutcomeDays(succeeded, "succeeded");
        requireOutcomeDays(filtered, "filtered");
        requireOutcomeDays(cancelled, "cancelled");
        requireOutcomeDays(expired, "expired");
        requireOutcomeDays(discarded, "discarded");
        if (deadLetters != null) {
            requireDeadLetterDays(deadLetters, "deadLetters");
        }
    }

    /**
     * Succeeded outcomes are not recorded ({@link Duration#ZERO}); non-success outcomes
     * (filtered, cancelled, expired, discarded) are kept 7 days; dead letters kept until revived or discarded.
     */
    public static Retention defaults() {
        return DEFAULTS;
    }

    /** Do not record any completion outcomes; dead letters kept until revived or discarded. */
    public static Retention none() {
        return NONE;
    }

    /** Every outcome kept for {@code outcomes}; dead letters kept until revived or discarded. */
    public static Retention allOutcomes(Duration outcomes) {
        return new Retention(outcomes, outcomes, outcomes, outcomes, outcomes, null);
    }

    public Retention withSucceeded(Duration succeeded) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    public Retention withFiltered(Duration filtered) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    public Retention withCancelled(Duration cancelled) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    public Retention withExpired(Duration expired) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    public Retention withDiscarded(Duration discarded) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    /** Dead letters are deleted this long after they died; null keeps them until revived or discarded. */
    public Retention withDeadLetters(@Nullable Duration deadLetters) {
        return new Retention(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    /** The retention of one outcome. */
    public Duration of(VardeAdmin.Outcome outcome) {
        return switch (Objects.requireNonNull(outcome, "outcome")) {
            case SUCCEEDED -> succeeded;
            case FILTERED -> filtered;
            case CANCELLED -> cancelled;
            case EXPIRED -> expired;
            case DISCARDED -> discarded;
        };
    }

    /** The longest outcome retention (dead letters excluded): how long this topic needs its partitions. */
    public Duration longestOutcome() {
        Duration max = succeeded;
        for (Duration d : new Duration[] { filtered, cancelled, expired, discarded }) {
            if (d.compareTo(max) > 0) {
                max = d;
            }
        }
        return max;
    }

    private static void requireOutcomeDays(Duration d, String name) {
        Objects.requireNonNull(d, name);
        if (d.isNegative()) {
            throw new IllegalArgumentException(name + " retention must be >= 0 days, was " + d);
        }
        if (!d.equals(Duration.ofDays(d.toDays()))) {
            throw new IllegalArgumentException(name + " retention must be whole days, was " + d);
        }
    }

    private static void requireDeadLetterDays(Duration d, String name) {
        Objects.requireNonNull(d, name);
        if (d.compareTo(Duration.ofDays(1)) < 0) {
            throw new IllegalArgumentException(name + " retention must be at least 1 day, was " + d);
        }
        if (!d.equals(Duration.ofDays(d.toDays()))) {
            throw new IllegalArgumentException(name + " retention must be whole days, was " + d);
        }
    }
}
