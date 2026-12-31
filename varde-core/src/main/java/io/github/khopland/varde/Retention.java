package io.github.khopland.varde;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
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
 * <p>Retention is whole days. Zero means the outcome is not recorded; dead letters are kept at least one day.
 * Housekeeping deletes older rows in batches. Recording an outcome costs an insert and later a delete per
 * task, so the high-volume one, {@code succeeded}, is off by default.
 */
public final class Retention {

    private static final Duration DEFAULT_OUTCOME = Duration.ofDays(7);

    private static final Retention DEFAULTS = new Retention(
        Duration.ZERO, DEFAULT_OUTCOME, DEFAULT_OUTCOME, DEFAULT_OUTCOME, DEFAULT_OUTCOME, null);

    private static final Retention NONE = allOutcomes(Duration.ZERO);

    private final Duration succeeded;
    private final Duration filtered;
    private final Duration cancelled;
    private final Duration expired;
    private final Duration discarded;
    private final @Nullable Duration deadLetters;

    Retention(
        Duration succeeded,
        Duration filtered,
        Duration cancelled,
        Duration expired,
        Duration discarded,
        @Nullable Duration deadLetters
    ) {
        requireDays(succeeded, 0, "succeeded");
        requireDays(filtered, 0, "filtered");
        requireDays(cancelled, 0, "cancelled");
        requireDays(expired, 0, "expired");
        requireDays(discarded, 0, "discarded");
        if (deadLetters != null) {
            requireDays(deadLetters, 1, "deadLetters");
        }
        this.succeeded = succeeded;
        this.filtered = filtered;
        this.cancelled = cancelled;
        this.expired = expired;
        this.discarded = discarded;
        this.deadLetters = deadLetters;
    }

    /** How long {@link Decision#success()} outcomes are kept (default {@link Duration#ZERO}: not recorded). */
    @JsonProperty("succeeded")
    public Duration succeeded() {
        return succeeded;
    }

    /** How long {@link Decision#filtered} outcomes are kept (default 7 days). */
    @JsonProperty("filtered")
    public Duration filtered() {
        return filtered;
    }

    /** How long cancelled tasks are kept (default 7 days). */
    @JsonProperty("cancelled")
    public Duration cancelled() {
        return cancelled;
    }

    /** How long tasks whose TTL ran out before they ran are kept (default 7 days). */
    @JsonProperty("expired")
    public Duration expired() {
        return expired;
    }

    /** How long dead letters discarded by an operator are kept as outcomes (default 7 days). */
    @JsonProperty("discarded")
    public Duration discarded() {
        return discarded;
    }

    /**
     * How long dead letters are kept before housekeeping deletes them, or null (the default)
     * to keep them until revived or discarded.
     */
    @JsonProperty("deadLetters")
    public @Nullable Duration deadLetters() {
        return deadLetters;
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

    /** The longest outcome retention (dead letters excluded). */
    public Duration longestOutcome() {
        return Collections.max(List.of(succeeded, filtered, cancelled, expired, discarded));
    }

    private static void requireDays(Duration retention, int min, String name) {
        Checks.atLeast(min, Objects.requireNonNull(retention, name).toDays(), name + " retention in days");
        if (retention.toDays() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(name + " retention must be at most " + Integer.MAX_VALUE + " days, was " + retention);
        }
        if (!retention.equals(Duration.ofDays(retention.toDays()))) {
            throw new IllegalArgumentException(name + " retention must be whole days, was " + retention);
        }
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof Retention other
            && succeeded.equals(other.succeeded)
            && filtered.equals(other.filtered)
            && cancelled.equals(other.cancelled)
            && expired.equals(other.expired)
            && discarded.equals(other.discarded)
            && Objects.equals(deadLetters, other.deadLetters);
    }

    @Override
    public int hashCode() {
        return Objects.hash(succeeded, filtered, cancelled, expired, discarded, deadLetters);
    }

    @Override
    public String toString() {
        return "Retention["
            + "succeeded=" + succeeded
            + ", filtered=" + filtered
            + ", cancelled=" + cancelled
            + ", expired=" + expired
            + ", discarded=" + discarded
            + ", deadLetters=" + deadLetters
            + ']';
    }
}
