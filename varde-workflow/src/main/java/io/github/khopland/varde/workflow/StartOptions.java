package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Options controlling how a workflow run is started. */
public record StartOptions(
    @Nullable Duration delay,
    @Nullable Instant runAt,
    @Nullable KeyUniqueness keyUniqueness
) {

    private static final StartOptions DEFAULTS = new StartOptions(null, null, null);

    public StartOptions {
        if (delay != null && runAt != null) {
            throw new IllegalArgumentException("Cannot specify both delay and runAt");
        }
        if (delay != null && delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative");
        }
    }

    public static StartOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private @Nullable Duration delay;
        private @Nullable Instant runAt;
        private @Nullable KeyUniqueness keyUniqueness;

        private Builder() {}

        public Builder delay(Duration delay) {
            this.delay = Objects.requireNonNull(delay, "delay");
            this.runAt = null;
            return this;
        }

        public Builder runAt(Instant runAt) {
            this.runAt = Objects.requireNonNull(runAt, "runAt");
            this.delay = null;
            return this;
        }

        public Builder keyUniqueness(KeyUniqueness keyUniqueness) {
            this.keyUniqueness = Objects.requireNonNull(keyUniqueness, "keyUniqueness");
            return this;
        }

        public StartOptions build() {
            return new StartOptions(delay, runAt, keyUniqueness);
        }
    }
}
