package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.RetryPolicy;
import java.time.Duration;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * How the runs of a workflow are executed and kept.
 *
 * @param concurrency        how many batches of runs a node works on at the same time
 * @param batchSize          how many runs a batch holds at most
 * @param stepConcurrency    how many steps of a batch, together, run at the same time
 * @param keyUniqueness      how long a run keeps its business key
 * @param retention          how long a finished run is kept
 * @param version            what new runs get as {@link Flow#workflowVersion()}
 * @param activationDeadline how long a batch may take before it is interrupted
 * @param retryPolicy        for steps that have none of their own
 */
@Experimental
public record WorkflowOptions(
    int concurrency, int batchSize, int stepConcurrency, KeyUniqueness keyUniqueness, Duration retention, int version,
    Duration activationDeadline, RetryPolicy retryPolicy
) {

    private static final WorkflowOptions DEFAULTS = builder().build();

    public WorkflowOptions {
        Checks.atLeast(1, concurrency, "concurrency");
        Checks.atLeast(1, batchSize, "batchSize");
        Checks.atLeast(1, stepConcurrency, "stepConcurrency");
        Checks.positive(retention, "retention");
        Checks.atLeast(1, version, "version");
        Checks.positive(activationDeadline, "activationDeadline");
        Checks.that(retryPolicy.budget() == null,
            "Workflow retry policies cannot have a time budget (giveUpAfter); limit attempts instead");
    }

    public static WorkflowOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int concurrency = 8;
        private int batchSize = 10;
        private int stepConcurrency = Pipeline.DEFAULT_STEP_CONCURRENCY;
        private KeyUniqueness keyUniqueness = KeyUniqueness.FOREVER;
        private Duration retention = Duration.ofDays(30);
        private int version = 1;
        private @Nullable Duration activationDeadline;
        private RetryPolicy retryPolicy = RetryPolicy.standard();

        private Builder() {}

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder stepConcurrency(int stepConcurrency) {
            this.stepConcurrency = stepConcurrency;
            return this;
        }

        public Builder keyUniqueness(KeyUniqueness keyUniqueness) {
            this.keyUniqueness = keyUniqueness;
            return this;
        }

        public Builder retention(Duration retention) {
            this.retention = retention;
            return this;
        }

        public Builder version(int version) {
            this.version = version;
            return this;
        }

        public Builder activationDeadline(Duration activationDeadline) {
            this.activationDeadline = activationDeadline;
            return this;
        }

        boolean hasActivationDeadline() {
            return activationDeadline != null;
        }

        /** The policy so far, to change a part of it. */
        public RetryPolicy retryPolicy() {
            return retryPolicy;
        }

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = retryPolicy;
            return this;
        }

        public WorkflowOptions build() {
            return new WorkflowOptions(concurrency, batchSize, stepConcurrency, keyUniqueness, retention, version,
                activationDeadline != null ? activationDeadline : Duration.ofMinutes(10), retryPolicy);
        }
    }
}
