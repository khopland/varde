package io.github.khopland.varde.workflow;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.RetryPolicy;

/**
 * Per-workflow configuration.
 *
 * <ul>
 *   <li>{@code concurrency}: most batches of this workflow one node runs at once.</li>
 *   <li>{@code batchSize}: most ready runs claimed together in one batch (default {@value #DEFAULT_BATCH_SIZE}).</li>
 *   <li>{@code stepConcurrency}: default per-batch concurrency cap for concurrent steps
 *       (default {@value #DEFAULT_STEP_CONCURRENCY}).</li>
 *   <li>{@code keyUniqueness}: how long a run claims its business key (default {@link KeyUniqueness#FOREVER}).</li>
 *   <li>{@code retention}: how long a finished run is kept; recorded in {@code workflow_run.expires_at}.</li>
 *   <li>{@code version}: the workflow code version recorded on new runs.</li>
 *   <li>{@code activationDeadline}: how long one batch activation may run without recording progress.</li>
 *   <li>{@code retryPolicy}: retry policy for failed steps/activations.</li>
 * </ul>
 */
public record WorkflowOptions(
    int concurrency,
    int batchSize,
    int stepConcurrency,
    KeyUniqueness keyUniqueness,
    Duration retention,
    int version,
    Duration activationDeadline,
    RetryPolicy retryPolicy
) {

    public static final int DEFAULT_CONCURRENCY = 8;
    public static final int DEFAULT_BATCH_SIZE = 10;
    public static final int DEFAULT_STEP_CONCURRENCY = Pipeline.DEFAULT_STEP_CONCURRENCY;
    public static final Duration DEFAULT_RETENTION = Duration.ofDays(30);
    public static final Duration DEFAULT_ACTIVATION_DEADLINE = Duration.ofMinutes(10);

    private static final WorkflowOptions DEFAULTS = builder().build();

    public WorkflowOptions {
        Objects.requireNonNull(keyUniqueness, "keyUniqueness");
        Objects.requireNonNull(retention, "retention");
        Objects.requireNonNull(activationDeadline, "activationDeadline");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        if (stepConcurrency < 1) {
            throw new IllegalArgumentException("stepConcurrency must be >= 1");
        }
        if (retention.isNegative() || retention.isZero()) {
            throw new IllegalArgumentException("retention must be > 0");
        }
        if (version < 1) {
            throw new IllegalArgumentException("version must be >= 1");
        }
        if (activationDeadline.isNegative() || activationDeadline.isZero()) {
            throw new IllegalArgumentException("activationDeadline must be > 0");
        }
        if (retryPolicy.budget() != null) {
            throw new IllegalArgumentException("Workflow retry policies cannot have a time budget (giveUpAfter); "
                + "limit attempts instead");
        }
    }

    public static WorkflowOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
            .concurrency(concurrency)
            .batchSize(batchSize)
            .stepConcurrency(stepConcurrency)
            .keyUniqueness(keyUniqueness)
            .retention(retention)
            .version(version)
            .activationDeadline(activationDeadline)
            .retryPolicy(retryPolicy);
    }

    public WorkflowOptions withKeyUniqueness(KeyUniqueness keyUniqueness) {
        return toBuilder().keyUniqueness(keyUniqueness).build();
    }

    public static final class Builder {
        private int concurrency = DEFAULT_CONCURRENCY;
        private int batchSize = DEFAULT_BATCH_SIZE;
        private int stepConcurrency = DEFAULT_STEP_CONCURRENCY;
        private KeyUniqueness keyUniqueness = KeyUniqueness.FOREVER;
        private Duration retention = DEFAULT_RETENTION;
        private int version = 1;
        private Duration activationDeadline = DEFAULT_ACTIVATION_DEADLINE;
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
            this.keyUniqueness = Objects.requireNonNull(keyUniqueness, "keyUniqueness");
            return this;
        }

        public Builder retention(Duration retention) {
            this.retention = Objects.requireNonNull(retention, "retention");
            return this;
        }

        public Builder version(int version) {
            this.version = version;
            return this;
        }

        public Builder activationDeadline(Duration activationDeadline) {
            this.activationDeadline = Objects.requireNonNull(activationDeadline, "activationDeadline");
            return this;
        }

        public RetryPolicy retryPolicy() {
            return retryPolicy;
        }

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            return this;
        }

        public WorkflowOptions build() {
            return new WorkflowOptions(
                concurrency,
                batchSize,
                stepConcurrency,
                keyUniqueness,
                retention,
                version,
                activationDeadline,
                retryPolicy
            );
        }
    }
}
