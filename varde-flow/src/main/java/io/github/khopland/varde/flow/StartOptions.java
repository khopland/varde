package io.github.khopland.varde.flow;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Per-start overrides for {@link VardeFlows#start(WorkflowRef, String, Object, StartOptions)}.
 *
 * @param keyUniqueness overrides the workflow's {@link WorkflowOptions#keyUniqueness()} for this run
 * @param delay         runs the first activation this long after the start commits
 * @param runAt         runs the first activation at this instant
 */
public record StartOptions(
    @Nullable KeyUniqueness keyUniqueness,
    @Nullable Duration delay,
    @Nullable Instant runAt
) {

    private static final StartOptions DEFAULTS = new StartOptions(null, null, null);

    public StartOptions {
        if (delay != null && runAt != null) {
            throw new IllegalArgumentException("Cannot specify both delay and runAt");
        }
        if (delay != null && delay.isNegative()) {
            throw new IllegalArgumentException("delay must be >= 0");
        }
    }

    public static StartOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private @Nullable KeyUniqueness keyUniqueness;
        private @Nullable Duration delay;
        private @Nullable Instant runAt;

        private Builder() {}

        public Builder keyUniqueness(KeyUniqueness keyUniqueness) {
            this.keyUniqueness = Objects.requireNonNull(keyUniqueness, "keyUniqueness");
            return this;
        }

        public Builder delay(Duration delay) {
            this.delay = Objects.requireNonNull(delay, "delay");
            return this;
        }

        public Builder runAt(Instant runAt) {
            this.runAt = Objects.requireNonNull(runAt, "runAt");
            return this;
        }

        public StartOptions build() {
            return new StartOptions(keyUniqueness, delay, runAt);
        }
    }
}
