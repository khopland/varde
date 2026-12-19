package io.github.khopland.varde.feed;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.RetryPolicy;

import org.jspecify.annotations.Nullable;

/**
 * Per-feed polling, concurrency, and health settings, mirroring {@link io.github.khopland.varde.TopicOptions}.
 *
 * @param dedupRetention          how long after an entry was last seen its deduplication key is kept, give or take
 *                                a day; an entry that comes back after that is taken for a new one
 * @param dedupScope              whether deduplication keys are persisted in Postgres or kept in memory per pass
 * @param healthOnError           how a failing partition of this feed affects aggregate health indicators
 * @param healthGracePeriod       how long a partition may fail before affecting aggregate health
 * @param maxConsecutiveFailures  auto-pause a partition after this many consecutive failures (0 = never auto-pause)
 * @param retryPolicy             optional retry policy for poll failures; {@code null} uses the default feed retry policy
 * @param healthOnPause           how a paused feed or non-completed paused partition affects health reporting
 * @param pauseGracePeriod        how long a pause is tolerated before {@code healthOnPause} takes effect
 */
public record FeedOptions(
    int pageSize,
    Duration pollInterval,
    int concurrency,
    PoisonPolicy poisonPolicy,
    @Nullable Boolean startPaused,
    Duration dedupRetention,
    DedupScope dedupScope,
    FeedHealthOnError healthOnError,
    Duration healthGracePeriod,
    int maxConsecutiveFailures,
    @Nullable RetryPolicy retryPolicy,
    FeedHealthOnPause healthOnPause,
    Duration pauseGracePeriod
) {

    public static final int DEFAULT_PAGE_SIZE = 100;
    public static final Duration DEFAULT_POLL_INTERVAL = Duration.ofSeconds(5);
    public static final int DEFAULT_CONCURRENCY = 4;
    public static final Duration DEFAULT_DEDUP_RETENTION = Duration.ofDays(90);
    public static final FeedHealthOnPause DEFAULT_HEALTH_ON_PAUSE = FeedHealthOnPause.IGNORE;
    public static final Duration DEFAULT_PAUSE_GRACE_PERIOD = Duration.ZERO;

    private static final FeedOptions DEFAULTS = new FeedOptions(DEFAULT_PAGE_SIZE, DEFAULT_POLL_INTERVAL, DEFAULT_CONCURRENCY);

    /** Options with the default {@link PoisonPolicy#HALT} and inherited {@code startPaused}. */
    public FeedOptions(int pageSize, Duration pollInterval, int concurrency) {
        this(pageSize, pollInterval, concurrency, PoisonPolicy.HALT, null);
    }

    /** Options with inherited {@code startPaused}. */
    public FeedOptions(int pageSize, Duration pollInterval, int concurrency, PoisonPolicy poisonPolicy) {
        this(pageSize, pollInterval, concurrency, poisonPolicy, null);
    }

    /** Options with the default {@code dedupRetention}. */
    public FeedOptions(int pageSize, Duration pollInterval, int concurrency, PoisonPolicy poisonPolicy, @Nullable Boolean startPaused) {
        this(pageSize, pollInterval, concurrency, poisonPolicy, startPaused, DEFAULT_DEDUP_RETENTION);
    }

    /** Options with default dedup scope, health policies, and retry policy. */
    public FeedOptions(
        int pageSize,
        Duration pollInterval,
        int concurrency,
        PoisonPolicy poisonPolicy,
        @Nullable Boolean startPaused,
        Duration dedupRetention
    ) {
        this(pageSize, pollInterval, concurrency, poisonPolicy, startPaused, dedupRetention,
            DedupScope.PERSISTENT, FeedHealthOnError.DOWN, Duration.ZERO, 0, null,
            DEFAULT_HEALTH_ON_PAUSE, DEFAULT_PAUSE_GRACE_PERIOD);
    }

    /** Options with default {@code healthOnPause} and {@code pauseGracePeriod}. */
    public FeedOptions(
        int pageSize,
        Duration pollInterval,
        int concurrency,
        PoisonPolicy poisonPolicy,
        @Nullable Boolean startPaused,
        Duration dedupRetention,
        DedupScope dedupScope,
        FeedHealthOnError healthOnError,
        Duration healthGracePeriod,
        int maxConsecutiveFailures,
        @Nullable RetryPolicy retryPolicy
    ) {
        this(pageSize, pollInterval, concurrency, poisonPolicy, startPaused, dedupRetention,
            dedupScope, healthOnError, healthGracePeriod, maxConsecutiveFailures, retryPolicy,
            DEFAULT_HEALTH_ON_PAUSE, DEFAULT_PAUSE_GRACE_PERIOD);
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
        Objects.requireNonNull(dedupRetention, "dedupRetention");
        if (!dedupRetention.isPositive()) {
            throw new IllegalArgumentException("dedupRetention must be > 0");
        }
        Objects.requireNonNull(dedupScope, "dedupScope");
        Objects.requireNonNull(healthOnError, "healthOnError");
        Objects.requireNonNull(healthGracePeriod, "healthGracePeriod");
        if (healthGracePeriod.isNegative()) {
            throw new IllegalArgumentException("healthGracePeriod must be >= 0");
        }
        if (maxConsecutiveFailures < 0) {
            throw new IllegalArgumentException("maxConsecutiveFailures must be >= 0, not " + maxConsecutiveFailures);
        }
        Objects.requireNonNull(healthOnPause, "healthOnPause");
        Objects.requireNonNull(pauseGracePeriod, "pauseGracePeriod");
        if (pauseGracePeriod.isNegative()) {
            throw new IllegalArgumentException("pauseGracePeriod must be >= 0");
        }
    }

    public static FeedOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Builder toBuilder() {
        return new Builder()
            .pageSize(pageSize)
            .pollInterval(pollInterval)
            .concurrency(concurrency)
            .poisonPolicy(poisonPolicy)
            .startPaused(startPaused)
            .dedupRetention(dedupRetention)
            .dedupScope(dedupScope)
            .healthOnError(healthOnError)
            .healthGracePeriod(healthGracePeriod)
            .maxConsecutiveFailures(maxConsecutiveFailures)
            .retryPolicy(retryPolicy)
            .healthOnPause(healthOnPause)
            .pauseGracePeriod(pauseGracePeriod);
    }

    public FeedOptions withPageSize(int pageSize) {
        return toBuilder().pageSize(pageSize).build();
    }

    public FeedOptions withPollInterval(Duration pollInterval) {
        return toBuilder().pollInterval(pollInterval).build();
    }

    public FeedOptions withConcurrency(int concurrency) {
        return toBuilder().concurrency(concurrency).build();
    }

    public FeedOptions withPoisonPolicy(PoisonPolicy poisonPolicy) {
        return toBuilder().poisonPolicy(poisonPolicy).build();
    }

    public FeedOptions withStartPaused(@Nullable Boolean startPaused) {
        return toBuilder().startPaused(startPaused).build();
    }

    public FeedOptions withDedupRetention(Duration dedupRetention) {
        return toBuilder().dedupRetention(dedupRetention).build();
    }

    public FeedOptions withDedupScope(DedupScope dedupScope) {
        return toBuilder().dedupScope(dedupScope).build();
    }

    public FeedOptions withHealthOnError(FeedHealthOnError healthOnError) {
        return toBuilder().healthOnError(healthOnError).build();
    }

    public FeedOptions withHealthGracePeriod(Duration healthGracePeriod) {
        return toBuilder().healthGracePeriod(healthGracePeriod).build();
    }

    public FeedOptions withMaxConsecutiveFailures(int maxConsecutiveFailures) {
        return toBuilder().maxConsecutiveFailures(maxConsecutiveFailures).build();
    }

    public FeedOptions withRetryPolicy(@Nullable RetryPolicy retryPolicy) {
        return toBuilder().retryPolicy(retryPolicy).build();
    }

    public FeedOptions withHealthOnPause(FeedHealthOnPause healthOnPause) {
        return toBuilder().healthOnPause(healthOnPause).build();
    }

    public FeedOptions withPauseGracePeriod(Duration pauseGracePeriod) {
        return toBuilder().pauseGracePeriod(pauseGracePeriod).build();
    }

    public static final class Builder {
        private int pageSize = DEFAULT_PAGE_SIZE;
        private Duration pollInterval = DEFAULT_POLL_INTERVAL;
        private int concurrency = DEFAULT_CONCURRENCY;
        private PoisonPolicy poisonPolicy = PoisonPolicy.HALT;
        private @Nullable Boolean startPaused;
        private Duration dedupRetention = DEFAULT_DEDUP_RETENTION;
        private DedupScope dedupScope = DedupScope.PERSISTENT;
        private FeedHealthOnError healthOnError = FeedHealthOnError.DOWN;
        private Duration healthGracePeriod = Duration.ZERO;
        private int maxConsecutiveFailures = 0;
        private @Nullable RetryPolicy retryPolicy;
        private FeedHealthOnPause healthOnPause = DEFAULT_HEALTH_ON_PAUSE;
        private Duration pauseGracePeriod = DEFAULT_PAUSE_GRACE_PERIOD;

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

        public Builder startPaused(@Nullable Boolean startPaused) {
            this.startPaused = startPaused;
            return this;
        }

        /**
         * How long after an entry was last seen its {@link FeedHandler#dedupKey deduplication key} is kept,
         * give or take a day. 90 days unless set.
         */
        public Builder dedupRetention(Duration dedupRetention) {
            this.dedupRetention = dedupRetention;
            return this;
        }

        /** How deduplication keys are scoped ({@link DedupScope#PERSISTENT} by default). */
        public Builder dedupScope(DedupScope dedupScope) {
            this.dedupScope = dedupScope;
            return this;
        }

        /** How failing partitions of this feed affect aggregate health indicators ({@link FeedHealthOnError#DOWN} by default). */
        public Builder healthOnError(FeedHealthOnError healthOnError) {
            this.healthOnError = healthOnError;
            return this;
        }

        /** How long a partition may fail before affecting aggregate health ({@link Duration#ZERO} by default). */
        public Builder healthGracePeriod(Duration healthGracePeriod) {
            this.healthGracePeriod = healthGracePeriod;
            return this;
        }

        /** Auto-pause a partition after this many consecutive poll failures ({@code 0} disables auto-pause). */
        public Builder maxConsecutiveFailures(int maxConsecutiveFailures) {
            this.maxConsecutiveFailures = maxConsecutiveFailures;
            return this;
        }

        /** Optional per-feed retry policy for poll failures; {@code null} uses the default feed retry policy. */
        public Builder retryPolicy(@Nullable RetryPolicy retryPolicy) {
            this.retryPolicy = retryPolicy;
            return this;
        }

        /** How a paused feed or non-completed paused partition affects Actuator health reporting. */
        public Builder healthOnPause(FeedHealthOnPause healthOnPause) {
            this.healthOnPause = Objects.requireNonNull(healthOnPause, "healthOnPause");
            return this;
        }

        /** How long a pause is tolerated before {@link #healthOnPause} takes effect (default 0s). */
        public Builder pauseGracePeriod(Duration pauseGracePeriod) {
            this.pauseGracePeriod = Objects.requireNonNull(pauseGracePeriod, "pauseGracePeriod");
            return this;
        }

        public FeedOptions build() {
            return new FeedOptions(
                pageSize, pollInterval, concurrency, poisonPolicy, startPaused, dedupRetention,
                dedupScope, healthOnError, healthGracePeriod, maxConsecutiveFailures, retryPolicy,
                healthOnPause, pauseGracePeriod);
        }
    }
}
