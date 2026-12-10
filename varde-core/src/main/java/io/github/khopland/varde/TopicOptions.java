package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

/**
 * Per-topic scheduling, concurrency, retry, and retention configuration.
 */
public record TopicOptions(
    Ordering ordering,
    boolean blockLaneOnDeadLetter,
    int maxActivePerGroup,
    RetryPolicy retryPolicy,
    int concurrency,
    int batchSize,
    Duration pollInterval,
    int succeededRetentionDays
) {

    public TopicOptions {
        Objects.requireNonNull(ordering, "ordering");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        Objects.requireNonNull(pollInterval, "pollInterval");
        if (maxActivePerGroup < 0) {
            throw new IllegalArgumentException("maxActivePerGroup must be >= 0");
        }
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1");
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be >= 1");
        }
        if (pollInterval.isZero() || pollInterval.isNegative()) {
            throw new IllegalArgumentException("pollInterval must be > 0");
        }
        if (succeededRetentionDays < 1) {
            throw new IllegalArgumentException("succeededRetentionDays must be >= 1");
        }
    }

    public static TopicOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private Ordering ordering = Ordering.FIFO;
        private boolean blockLaneOnDeadLetter = false;
        private int maxActivePerGroup = 0;
        private RetryPolicy retryPolicy = RetryPolicy.standard();
        private int concurrency = 4;
        private int batchSize = 10;
        private Duration pollInterval = Duration.ofMillis(250);
        private int succeededRetentionDays = 7;

        public Builder ordering(Ordering ordering) {
            this.ordering = Objects.requireNonNull(ordering, "ordering");
            return this;
        }

        public Builder blockLaneOnDeadLetter(boolean block) {
            this.blockLaneOnDeadLetter = block;
            return this;
        }

        public Builder maxActivePerGroup(int maxActivePerGroup) {
            this.maxActivePerGroup = maxActivePerGroup;
            return this;
        }

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            return this;
        }

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder pollInterval(Duration pollInterval) {
            this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval");
            return this;
        }

        public Builder succeededRetentionDays(int days) {
            this.succeededRetentionDays = days;
            return this;
        }

        public TopicOptions build() {
            return new TopicOptions(
                ordering,
                blockLaneOnDeadLetter,
                maxActivePerGroup,
                retryPolicy,
                concurrency,
                batchSize,
                pollInterval,
                succeededRetentionDays
            );
        }
    }
}
