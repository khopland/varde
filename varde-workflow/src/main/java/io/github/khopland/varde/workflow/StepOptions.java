package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.RetryPolicy;

import org.jspecify.annotations.Nullable;

/** Per-step retry and timeout options. */
public record StepOptions(
    @Nullable RetryPolicy retryPolicy,
    @Nullable Duration timeout
) {

    private static final StepOptions DEFAULTS = new StepOptions(null, null);

    public StepOptions {
        if (timeout != null && (timeout.isNegative() || timeout.isZero())) {
            throw new IllegalArgumentException("timeout must be > 0");
        }
        if (retryPolicy != null && retryPolicy.budget() != null) {
            throw new IllegalArgumentException("Step retry policies cannot have a time budget (giveUpAfter)");
        }
    }

    public static StepOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        Builder b = new Builder();
        if (retryPolicy != null) {
            b.retryPolicy(retryPolicy);
        }
        if (timeout != null) {
            b.timeout(timeout);
        }
        return b;
    }

    public static final class Builder {
        private @Nullable RetryPolicy retryPolicy;
        private @Nullable Duration timeout;

        private Builder() {}

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = Objects.requireNonNull(timeout, "timeout");
            return this;
        }

        public StepOptions build() {
            return new StepOptions(retryPolicy, timeout);
        }
    }
}
