package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.time.Instant;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * When to start a run, and for how long its business key is taken. Each method returns a changed copy:
 * {@code StartOptions.defaults().delay(Duration.ofHours(1))}.
 */
@Experimental
public record StartOptions(@Nullable Duration delay, @Nullable Instant runAt, @Nullable KeyUniqueness keyUniqueness) {

    private static final StartOptions DEFAULTS = new StartOptions(null, null, null);

    /** Starts at once, with the {@link WorkflowOptions#keyUniqueness} of the workflow. */
    public static StartOptions defaults() {
        return DEFAULTS;
    }

    public StartOptions delay(Duration time) {
        return new StartOptions(Checks.notNegative(time, "delay"), null, keyUniqueness);
    }

    public StartOptions runAt(Instant time) {
        return new StartOptions(null, time, keyUniqueness);
    }

    public StartOptions keyUniqueness(KeyUniqueness uniqueness) {
        return new StartOptions(delay, runAt, uniqueness);
    }

    /** When the run starts, or null for now. */
    @Nullable Instant startsAt(Instant now) {
        Instant at = delay != null ? now.plus(delay) : runAt;
        return at != null && at.isAfter(now) ? at : null;
    }
}
