package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.Objects;

/**
 * Per-feed polling and concurrency settings, mirroring {@link io.github.khopland.varde.TopicOptions}.
 */
public record FeedOptions(int pageSize, Duration pollInterval, int concurrency, PoisonPolicy poisonPolicy) {

    public static final int DEFAULT_PAGE_SIZE = 100;
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(5);
    public static final int DEFAULT_CONCURRENCY = 4;

    private static final FeedOptions DEFAULTS = new FeedOptions(DEFAULT_PAGE_SIZE, DEFAULT_POLL_INTERVAL, DEFAULT_CONCURRENCY);

    /** Options with the default {@link PoisonPolicy#HALT}. */
    public FeedOptions(int pageSize, Duration pollInterval, int concurrency) {
        this(pageSize, pollInterval, concurrency, PoisonPolicy.HALT);
    }

    public FeedOptions {
        if (pageSize < 1) {
            throw new IllegalArgumentException("pageSize must be >= 1, not " + pageSize);
        }
        Objects.requireNonNull(pollInterval, "pollInterval");
        if (pollInterval.isNegative() || pollInterval.isZero()) {
            throw new IllegalArgumentException("pollInterval must be > 0");
        }
        if (concurrency < 1) {
            throw new IllegalArgumentException("concurrency must be >= 1, not " + concurrency);
        }
        Objects.requireNonNull(poisonPolicy, "poisonPolicy");
    }

    public static FeedOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public FeedOptions withPageSize(int pageSize) {
        return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy);
    }

    public FeedOptions withPollInterval(Duration pollInterval) {
        return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy);
    }

    public FeedOptions withConcurrency(int concurrency) {
        return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy);
    }

    public FeedOptions withPoisonPolicy(PoisonPolicy poisonPolicy) {
        return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy);
    }

    public static final class Builder {
        private int pageSize = DEFAULT_PAGE_SIZE;
        private Duration pollInterval = DEFAULT_POLL_INTERVAL;
        private int concurrency = DEFAULT_CONCURRENCY;
        private PoisonPolicy poisonPolicy = PoisonPolicy.HALT;

        private Builder() {}

        public Builder pageSize(int pageSize) {
            this.pageSize = pageSize;
            return this;
        }

        public Builder pollInterval(Duration pollInterval) {
            this.pollInterval = pollInterval;
            return this;
        }

        public Builder concurrency(int concurrency) {
            this.concurrency = concurrency;
            return this;
        }

        public Builder poisonPolicy(PoisonPolicy poisonPolicy) {
            this.poisonPolicy = poisonPolicy;
            return this;
        }

        public FeedOptions build() {
            return new FeedOptions(pageSize, pollInterval, concurrency, poisonPolicy);
        }
    }
}
