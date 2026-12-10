package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

/**
 * Per-topic scheduling, concurrency, retry, deadline, and retention configuration.
 *
 * <ul>
 *   <li>{@code concurrency}: for a {@link TaskHandler}, the most tasks this node runs at once for the
 *       topic; for a {@link BatchHandler}, the most batches.</li>
 *   <li>{@code batchSize}: the most tasks one claim fetches. A {@link TaskHandler} topic runs each claimed
 *       batch in parallel (one virtual thread per task) and commits it in one transaction, so a claim never
 *       fetches more than {@code concurrency} tasks.</li>
 *   <li>{@code batchDeadline}: how long a handler execution may run before its virtual thread is interrupted
 *       and failed, unless extended with {@link Task#extendDeadline(Duration)}.</li>
 *   <li>{@code succeededRetentionDays}: how long finished tasks (outcome and payload, for replay) are kept.
 *       Topics share daily partitions, so the longest retention of any topic is dropped by partition and
 *       topics with a shorter one are purged row by row.</li>
 *   <li>{@code settingsVersion}: monotonic version for stored topic settings in {@code varde.topic}.
 *       Bump this whenever changing persisted settings (ordering, retry policy, group cap, dead-letter
 *       lane blocking, or retention) so newer nodes upgrade the row while restarting older nodes never
 *       overwrite it.</li>
 * </ul>
 */
public record TopicOptions(
    Ordering ordering,
    boolean blockLaneOnDeadLetter,
    int maxActivePerGroup,
    RetryPolicy retryPolicy,
    int concurrency,
    int batchSize,
    Duration pollInterval,
    int succeededRetentionDays,
    int settingsVersion,
    Duration batchDeadline
) {

    public static final Duration DEFAULT_BATCH_DEADLINE = Duration.ofMinutes(30);

    public TopicOptions {
        Objects.requireNonNull(ordering, "ordering");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        Objects.requireNonNull(pollInterval, "pollInterval");
        Objects.requireNonNull(batchDeadline, "batchDeadline");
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
        if (settingsVersion < 0) {
            throw new IllegalArgumentException("settingsVersion must be >= 0");
        }
        if (batchDeadline.isZero() || batchDeadline.isNegative()) {
            throw new IllegalArgumentException("batchDeadline must be > 0");
        }
    }

    public TopicOptions(
        Ordering ordering,
        boolean blockLaneOnDeadLetter,
        int maxActivePerGroup,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        int succeededRetentionDays
    ) {
        this(
            ordering,
            blockLaneOnDeadLetter,
            maxActivePerGroup,
            retryPolicy,
            concurrency,
            batchSize,
            pollInterval,
            succeededRetentionDays,
            0,
            DEFAULT_BATCH_DEADLINE
        );
    }

    public TopicOptions(
        Ordering ordering,
        boolean blockLaneOnDeadLetter,
        int maxActivePerGroup,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        int succeededRetentionDays,
        int settingsVersion
    ) {
        this(
            ordering,
            blockLaneOnDeadLetter,
            maxActivePerGroup,
            retryPolicy,
            concurrency,
            batchSize,
            pollInterval,
            succeededRetentionDays,
            settingsVersion,
            DEFAULT_BATCH_DEADLINE
        );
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
        private int settingsVersion = 0;
        private Duration batchDeadline = DEFAULT_BATCH_DEADLINE;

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

        public Builder settingsVersion(int settingsVersion) {
            this.settingsVersion = settingsVersion;
            return this;
        }

        public Builder batchDeadline(Duration batchDeadline) {
            this.batchDeadline = Objects.requireNonNull(batchDeadline, "batchDeadline");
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
                succeededRetentionDays,
                settingsVersion,
                batchDeadline
            );
        }
    }
}
