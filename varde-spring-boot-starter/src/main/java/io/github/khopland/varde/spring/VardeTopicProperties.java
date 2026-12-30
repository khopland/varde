package io.github.khopland.varde.spring;

import java.time.Duration;

import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;

/**
 * Per-topic option overrides under {@code varde.defaults.*} and {@code varde.topics.<name>.*}.
 */
public final class VardeTopicProperties {

    private @Nullable Ordering ordering;
    private @Nullable Boolean synchronousCommit;
    private @Nullable Integer concurrency;
    private @Nullable Integer batchSize;
    private @Nullable Duration pollInterval;
    private @Nullable Duration listeningPollInterval;
    private @Nullable Duration batchDeadline;
    private @Nullable Duration executionTimeout;
    private @Nullable Duration batchWait;
    private @Nullable Integer settingsVersion;
    private @Nullable Boolean startPaused;
    private @Nullable Boolean replaceable;
    private @Nullable LaneBlocking laneBlocking;
    private @Nullable Integer maxConcurrencyPerKey;
    private final RetryOverride retry = new RetryOverride();
    private final RetentionOverride retention = new RetentionOverride();

    public @Nullable Ordering getOrdering() {
        return ordering;
    }

    public void setOrdering(@Nullable Ordering ordering) {
        this.ordering = ordering;
    }

    public @Nullable Boolean getSynchronousCommit() {
        return synchronousCommit;
    }

    public void setSynchronousCommit(@Nullable Boolean synchronousCommit) {
        this.synchronousCommit = synchronousCommit;
    }

    public @Nullable Integer getConcurrency() {
        return concurrency;
    }

    public void setConcurrency(@Nullable Integer concurrency) {
        this.concurrency = concurrency;
    }

    public @Nullable Integer getBatchSize() {
        return batchSize;
    }

    public void setBatchSize(@Nullable Integer batchSize) {
        this.batchSize = batchSize;
    }

    public @Nullable Duration getPollInterval() {
        return pollInterval;
    }

    public void setPollInterval(@Nullable Duration pollInterval) {
        this.pollInterval = pollInterval;
    }

    public @Nullable Duration getListeningPollInterval() {
        return listeningPollInterval;
    }

    public void setListeningPollInterval(@Nullable Duration listeningPollInterval) {
        this.listeningPollInterval = listeningPollInterval;
    }

    public @Nullable Duration getBatchDeadline() {
        return batchDeadline;
    }

    public void setBatchDeadline(@Nullable Duration batchDeadline) {
        this.batchDeadline = batchDeadline;
    }

    /** How long a task may wait for others that go to the database with it; see {@code TopicOptions.batchWait}. */
    public @Nullable Duration getBatchWait() {
        return batchWait;
    }

    public void setBatchWait(@Nullable Duration batchWait) {
        this.batchWait = batchWait;
    }

    /** A hard limit on one handler execution, which handlers cannot extend; see {@code TopicOptions.executionTimeout}. */
    public @Nullable Duration getExecutionTimeout() {
        return executionTimeout;
    }

    public void setExecutionTimeout(@Nullable Duration executionTimeout) {
        this.executionTimeout = executionTimeout;
    }

    public @Nullable Integer getSettingsVersion() {
        return settingsVersion;
    }

    public void setSettingsVersion(@Nullable Integer settingsVersion) {
        this.settingsVersion = settingsVersion;
    }

    public @Nullable Boolean getStartPaused() {
        return startPaused;
    }

    public void setStartPaused(@Nullable Boolean startPaused) {
        this.startPaused = startPaused;
    }

    public @Nullable Boolean getReplaceable() {
        return replaceable;
    }

    public void setReplaceable(@Nullable Boolean replaceable) {
        this.replaceable = replaceable;
    }

    public @Nullable LaneBlocking getLaneBlocking() {
        return laneBlocking;
    }

    public void setLaneBlocking(@Nullable LaneBlocking laneBlocking) {
        this.laneBlocking = laneBlocking;
    }

    /** For {@code FAIR} topics: the most tasks of one fairness key running at once across the cluster. */
    public @Nullable Integer getMaxConcurrencyPerKey() {
        return maxConcurrencyPerKey;
    }

    public void setMaxConcurrencyPerKey(@Nullable Integer maxConcurrencyPerKey) {
        this.maxConcurrencyPerKey = maxConcurrencyPerKey;
    }

    public RetryOverride getRetry() {
        return retry;
    }

    public RetentionOverride getRetention() {
        return retention;
    }

    TopicOptions applyTo(TopicOptions base) {
        TopicOptions.Builder b = base.toBuilder()
            .retryPolicy(retry.applyTo(base.retryPolicy()))
            .retention(retention.applyTo(base.retention()));
        applyFields(b);
        return b.build();
    }

    void applyToBuilder(TopicOptions.Builder b) {
        if (retry.hasAnyOverride()) {
            b.retryPolicy(retry.applyTo(TopicOptions.defaults().retryPolicy()));
        }
        if (retention.hasAnyOverride()) {
            b.retention(retention.applyTo(Retention.defaults()));
        }
        applyFields(b);
    }

    private void applyFields(TopicOptions.Builder b) {
        if (ordering != null) {
            b.ordering(ordering);
        }
        if (synchronousCommit != null) {
            b.synchronousCommit(synchronousCommit);
        }
        if (concurrency != null) {
            b.concurrency(concurrency);
        }
        if (batchSize != null) {
            b.batchSize(batchSize);
        }
        if (pollInterval != null) {
            b.pollInterval(pollInterval);
        }
        if (settingsVersion != null) {
            b.settingsVersion(settingsVersion);
        }
        if (batchDeadline != null) {
            b.batchDeadline(batchDeadline);
        }
        if (executionTimeout != null) {
            b.executionTimeout(executionTimeout);
        }
        if (batchWait != null) {
            b.batchWait(batchWait);
        }
        if (listeningPollInterval != null) {
            b.listeningPollInterval(listeningPollInterval);
        }
        if (startPaused != null) {
            b.startPaused(startPaused);
        }
        if (replaceable != null) {
            b.replaceable(replaceable);
        }
        if (laneBlocking != null) {
            b.laneBlocking(laneBlocking);
        }
        if (maxConcurrencyPerKey != null) {
            b.maxConcurrencyPerKey(maxConcurrencyPerKey);
        }
    }

    /**
     * Per-topic retention overrides under {@code varde.topics.<name>.retention.*} (whole days, e.g. {@code 14d}).
     * Unset values keep the topic's code-defined retention. {@code dead-letters} deletes dead letters that long
     * after they died; leave it unset to keep them until revived or discarded.
     */
    public static final class RetentionOverride {
        private @Nullable Duration succeeded;
        private @Nullable Duration filtered;
        private @Nullable Duration cancelled;
        private @Nullable Duration expired;
        private @Nullable Duration discarded;
        private @Nullable Duration deadLetters;

        public @Nullable Duration getSucceeded() {
            return succeeded;
        }

        public void setSucceeded(@Nullable Duration succeeded) {
            this.succeeded = succeeded;
        }

        public @Nullable Duration getFiltered() {
            return filtered;
        }

        public void setFiltered(@Nullable Duration filtered) {
            this.filtered = filtered;
        }

        public @Nullable Duration getCancelled() {
            return cancelled;
        }

        public void setCancelled(@Nullable Duration cancelled) {
            this.cancelled = cancelled;
        }

        public @Nullable Duration getExpired() {
            return expired;
        }

        public void setExpired(@Nullable Duration expired) {
            this.expired = expired;
        }

        public @Nullable Duration getDiscarded() {
            return discarded;
        }

        public void setDiscarded(@Nullable Duration discarded) {
            this.discarded = discarded;
        }

        public @Nullable Duration getDeadLetters() {
            return deadLetters;
        }

        public void setDeadLetters(@Nullable Duration deadLetters) {
            this.deadLetters = deadLetters;
        }

        boolean hasAnyOverride() {
            return succeeded != null || filtered != null || cancelled != null
                || expired != null || discarded != null || deadLetters != null;
        }

        Retention applyTo(Retention base) {
            Retention r = base;
            if (succeeded != null) {
                r = r.withSucceeded(succeeded);
            }
            if (filtered != null) {
                r = r.withFiltered(filtered);
            }
            if (cancelled != null) {
                r = r.withCancelled(cancelled);
            }
            if (expired != null) {
                r = r.withExpired(expired);
            }
            if (discarded != null) {
                r = r.withDiscarded(discarded);
            }
            if (deadLetters != null) {
                r = r.withDeadLetters(deadLetters);
            }
            return r;
        }
    }

    /** Per-topic retry overrides under {@code varde.topics.<name>.retry.*}; preserves Java exception classifiers. */
    public static final class RetryOverride {
        private @Nullable Duration initialDelay;
        private @Nullable Duration maxDelay;
        private @Nullable Double multiplier;
        private @Nullable Double jitter;
        private @Nullable Integer maxAttempts;
        private @Nullable Duration budget;
        private @Nullable Boolean forever;

        public @Nullable Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(@Nullable Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public @Nullable Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(@Nullable Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public @Nullable Double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(@Nullable Double multiplier) {
            this.multiplier = multiplier;
        }

        public @Nullable Double getJitter() {
            return jitter;
        }

        public void setJitter(@Nullable Double jitter) {
            this.jitter = jitter;
        }

        public @Nullable Integer getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(@Nullable Integer maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public @Nullable Duration getBudget() {
            return budget;
        }

        public void setBudget(@Nullable Duration budget) {
            this.budget = budget;
        }

        public @Nullable Boolean getForever() {
            return forever;
        }

        public void setForever(@Nullable Boolean forever) {
            this.forever = forever;
        }

        boolean hasAnyOverride() {
            return initialDelay != null || maxDelay != null || multiplier != null || jitter != null
                || maxAttempts != null || budget != null || forever != null;
        }

        RetryPolicy applyTo(RetryPolicy base) {
            RetryPolicy current = base;
            if (initialDelay != null || maxDelay != null) {
                current = current.withBackoff(
                    initialDelay != null ? initialDelay : current.initialDelay(),
                    maxDelay != null ? maxDelay : current.maxDelay()
                );
            }
            if (multiplier != null) {
                current = current.withMultiplier(multiplier);
            }
            if (jitter != null) {
                current = current.withJitter(jitter);
            }
            if (Boolean.TRUE.equals(forever)) {
                current = current.forever();
            } else if (budget != null) {
                current = current.giveUpAfter(budget);
            } else if (maxAttempts != null) {
                current = current.attempts(maxAttempts);
            }
            return current;
        }
    }
}
