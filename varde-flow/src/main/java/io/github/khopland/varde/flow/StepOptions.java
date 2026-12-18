package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.RetryPolicy;

import org.jspecify.annotations.Nullable;

/**
 * Per-step execution options for {@link Flow#step(String, StepOptions, ThrowingSupplier)} and
 * {@link Flow#run(String, StepOptions, ThrowingRunnable)}: per-step retry policy, execution timeout,
 * and whether exhausted step failures are journaled and rethrown as {@link StepFailedException} so
 * workflow code can catch them deterministically across replays.
 */
public final class StepOptions {

    private static final StepOptions DEFAULTS = builder().build();

    private final @Nullable RetryPolicy retryPolicy;
    private final @Nullable Duration timeout;
    private final boolean catchable;

    private StepOptions(@Nullable RetryPolicy retryPolicy, @Nullable Duration timeout, boolean catchable) {
        this.retryPolicy = retryPolicy;
        this.timeout = timeout;
        this.catchable = catchable;
    }

    public static StepOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Per-step retry policy, or null to let failures bubble up to the workflow's own retry policy. */
    public @Nullable RetryPolicy retryPolicy() {
        return retryPolicy;
    }

    /**
     * Maximum wall-clock duration for a single attempt of this step, or null for no step-level timeout. An attempt that
     * takes longer is interrupted but not waited for, so one that ignores the interrupt can overlap the next attempt.
     */
    public @Nullable Duration timeout() {
        return timeout;
    }

    /**
     * Whether a terminal step failure (after per-step retries are exhausted) is recorded in the journal
     * and thrown as {@link StepFailedException}, allowing the workflow to catch and handle it deterministically.
     */
    public boolean catchable() {
        return catchable;
    }

    public static final class Builder {
        private @Nullable RetryPolicy retryPolicy;
        private @Nullable Duration timeout;
        private boolean catchable;

        private Builder() {}

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            return this;
        }

        public Builder timeout(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("Step timeout must be positive: " + timeout);
            }
            this.timeout = timeout;
            return this;
        }

        public Builder catchable(boolean catchable) {
            this.catchable = catchable;
            return this;
        }

        public StepOptions build() {
            return new StepOptions(retryPolicy, timeout, catchable);
        }
    }
}
