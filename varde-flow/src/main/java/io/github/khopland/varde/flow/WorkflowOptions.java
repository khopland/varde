package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.RetryPolicy;

/**
 * Per-workflow configuration.
 *
 * <ul>
 *   <li>{@code concurrency}: the most activations of this workflow one node runs at once (the driver topic's
 *       concurrency).</li>
 *   <li>{@code keyUniqueness}: how long a run claims its business key (default {@link KeyUniqueness#FOREVER}).</li>
 *   <li>{@code retention}: how long a finished run is kept; recorded in {@code flow_run.expires_at}.</li>
 *   <li>{@code version}: the workflow code version recorded on new runs ({@link Flow#workflowVersion()}).</li>
 *   <li>{@code activationDeadline}: how long one activation may run without recording progress; every journal write
 *       extends the deadline by this much again.</li>
 *   <li>{@code retryPolicy}: what happens when the workflow throws. The activation is retried with this policy's
 *       backoff, replaying the journal, until it has failed {@code maxAttempts} times in a row without recording
 *       progress; then the run fails. Exceptions matching {@link RetryPolicy#deadLetterAt} fail the run at once,
 *       and {@link RetryPolicy#notCounting} ones retry without using up an attempt. Time budgets
 *       ({@link RetryPolicy#giveUpAfter}) are not supported.</li>
 * </ul>
 */
public record WorkflowOptions(
    int concurrency,
    KeyUniqueness keyUniqueness,
    Duration retention,
    int version,
    Duration activationDeadline,
    RetryPolicy retryPolicy
) {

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
        private int concurrency = 8;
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
            return new WorkflowOptions(concurrency, keyUniqueness, retention, version, activationDeadline, retryPolicy);
        }
    }
}
