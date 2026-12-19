package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Per-topic scheduling, concurrency, retry, deadline, durability, and retention configuration.
 *
 * <ul>
 *   <li>{@code concurrency}: for a {@link TaskHandler}, the most tasks this node runs at once for the
 *       topic; for a {@link BatchHandler}, the most batches.</li>
 *   <li>{@code batchSize}: the most tasks one claim fetches. A {@link TaskHandler} topic runs each claimed
 *       batch in parallel (one virtual thread per task), so a claim never fetches more than
 *       {@code concurrency} tasks. Tasks that finish together are committed together. A task that runs longer
 *       than the rest of its batch is committed on its own and does not keep the worker from claiming more,
 *       unless the topic uses a {@link BatchContext}, which always spans the whole batch.</li>
 *   <li>{@code batchDeadline}: how long a handler execution may run before its virtual thread is interrupted
 *       and failed, unless extended with {@link Task#extendDeadline(Duration)}. A deadline over two seconds may
 *       be noticed up to a quarter of a second late.</li>
 *   <li>{@code pollInterval} / {@code listeningPollInterval}: how long an idle worker waits before polling
 *       again. While this node's {@code LISTEN} connection is up, pushes, completions, admin actions and
 *       housekeeping on any node wake workers directly, so an idle worker only polls every
 *       {@code max(pollInterval, listeningPollInterval)} as a safety net. Pushes made directly via SQL
 *       (e.g. CDC triggers) or through {@code varde.on(connection)} without {@code afterCommit()} do not
 *       notify, so topics fed that way should set {@code listeningPollInterval} to their {@code pollInterval}.</li>
 *   <li>{@code retention}: how long finished tasks (outcome and payload, for replay) are kept, per outcome,
 *       and optionally how long dead letters are kept. See {@link Retention}.</li>
 *   <li>{@code replaceable}: whether pushes use {@link Insertion#REPLACE} or {@link Insertion#SUPERSEDE} or the
 *       topic's waiting tasks are cancelled by key ({@link Varde#cancelPending(String, String)}). A replaceable topic
 *       indexes its non-active tasks by key, which costs each push an index entry; on any other topic those operations
 *       scan the topic's tasks. Stored in {@code varde.topic}.</li>
 *   <li>{@code laneBlocking}: head-of-line blocking policy for {@link Ordering#SINGULAR} topics when a task for an
 *       identifier is dead-lettered (and optionally suspended). Must be {@link LaneBlocking#NONE} for
 *       {@link Ordering#FIFO} topics. Stored in {@code varde.topic}.</li>
 *   <li>{@code settingsVersion}: monotonic version for stored topic settings in {@code varde.topic}.
 *       Bump this whenever changing persisted settings (ordering, laneBlocking, replaceable, retry policy, retention,
 *       or dead-letter auto-revive) so newer nodes upgrade the row while restarting older nodes never overwrite it.</li>
 *   <li>{@code deadLetterAutoRevive}: optional policy for automatically reviving dead-lettered tasks after a delay,
 *       with an optional maximum number of automatic revivals. {@code null} disables automatic revival. Stored in
 *       {@code varde.topic}.</li>
 *   <li>{@code synchronousCommit}: optional per-topic override for Postgres {@code synchronous_commit} on
 *       Varde-owned transactions and auto-commit queue operations ({@code null} inherits
 *       {@link Varde.Builder#synchronousCommit(boolean)}).</li>
 *   <li>{@code healthPolicy}: optional local SLA thresholds (maximum failure rate and/or maximum ready-task
 *       idle time) checked by {@link Varde#health()}. Not stored in {@code varde.topic}.</li>
 * </ul>
 */
public record TopicOptions(
    Ordering ordering,
    RetryPolicy retryPolicy,
    int concurrency,
    int batchSize,
    Duration pollInterval,
    Retention retention,
    int settingsVersion,
    Duration batchDeadline,
    Duration listeningPollInterval,
    @Nullable Boolean synchronousCommit,
    @Nullable Boolean startPaused,
    boolean replaceable,
    @Nullable DeadLetterAutoRevive deadLetterAutoRevive,
    @Nullable TopicHealthPolicy healthPolicy,
    LaneBlocking laneBlocking
) {

    public TopicOptions(
        Ordering ordering,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        Retention retention,
        int settingsVersion,
        Duration batchDeadline,
        Duration listeningPollInterval,
        @Nullable Boolean synchronousCommit,
        @Nullable Boolean startPaused,
        boolean replaceable,
        @Nullable DeadLetterAutoRevive deadLetterAutoRevive,
        @Nullable TopicHealthPolicy healthPolicy
    ) {
        this(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention,
            settingsVersion, batchDeadline, listeningPollInterval, synchronousCommit, startPaused,
            replaceable, deadLetterAutoRevive, healthPolicy, LaneBlocking.NONE);
    }

    public TopicOptions(
        Ordering ordering,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        Retention retention,
        int settingsVersion,
        Duration batchDeadline,
        Duration listeningPollInterval,
        @Nullable Boolean synchronousCommit,
        @Nullable Boolean startPaused,
        boolean replaceable,
        @Nullable DeadLetterAutoRevive deadLetterAutoRevive
    ) {
        this(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention,
            settingsVersion, batchDeadline, listeningPollInterval, synchronousCommit, startPaused,
            replaceable, deadLetterAutoRevive, null, LaneBlocking.NONE);
    }

    public TopicOptions(
        Ordering ordering,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        Retention retention,
        int settingsVersion,
        Duration batchDeadline,
        Duration listeningPollInterval,
        @Nullable Boolean synchronousCommit,
        @Nullable Boolean startPaused,
        boolean replaceable
    ) {
        this(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention,
            settingsVersion, batchDeadline, listeningPollInterval, synchronousCommit, startPaused,
            replaceable, null, null, LaneBlocking.NONE);
    }

    public TopicOptions(
        Ordering ordering,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        Retention retention,
        int settingsVersion,
        Duration batchDeadline,
        Duration listeningPollInterval,
        @Nullable Boolean synchronousCommit,
        @Nullable Boolean startPaused
    ) {
        this(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention,
            settingsVersion, batchDeadline, listeningPollInterval, synchronousCommit, startPaused,
            false, null, null, LaneBlocking.NONE);
    }

    public TopicOptions(
        Ordering ordering,
        RetryPolicy retryPolicy,
        int concurrency,
        int batchSize,
        Duration pollInterval,
        Retention retention,
        int settingsVersion,
        Duration batchDeadline,
        Duration listeningPollInterval,
        @Nullable Boolean synchronousCommit
    ) {
        this(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention,
            settingsVersion, batchDeadline, listeningPollInterval, synchronousCommit, null,
            false, null, null, LaneBlocking.NONE);
    }

    public static final Duration DEFAULT_BATCH_DEADLINE = Duration.ofMinutes(30);
    public static final Duration DEFAULT_LISTENING_POLL_INTERVAL = Duration.ofSeconds(2);

    public TopicOptions {
        Objects.requireNonNull(ordering, "ordering");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        Objects.requireNonNull(pollInterval, "pollInterval");
        Objects.requireNonNull(retention, "retention");
        Objects.requireNonNull(batchDeadline, "batchDeadline");
        Objects.requireNonNull(listeningPollInterval, "listeningPollInterval");
        Objects.requireNonNull(laneBlocking, "laneBlocking");
        if (laneBlocking != LaneBlocking.NONE && ordering != Ordering.SINGULAR) {
            throw new IllegalArgumentException(
                "laneBlocking=" + laneBlocking + " requires Ordering.SINGULAR (got " + ordering + ")");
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
        if (settingsVersion < 0) {
            throw new IllegalArgumentException("settingsVersion must be >= 0");
        }
        if (batchDeadline.isZero() || batchDeadline.isNegative()) {
            throw new IllegalArgumentException("batchDeadline must be > 0");
        }
        if (listeningPollInterval.isZero() || listeningPollInterval.isNegative()) {
            throw new IllegalArgumentException("listeningPollInterval must be > 0");
        }
    }

    /** The idle poll interval in effect while this node's {@code LISTEN} connection is up. */
    public Duration effectiveListeningPollInterval() {
        return pollInterval.compareTo(listeningPollInterval) >= 0 ? pollInterval : listeningPollInterval;
    }

    public static TopicOptions defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Returns a builder pre-filled with this instance's values. */
    public Builder toBuilder() {
        return new Builder()
            .ordering(ordering)
            .retryPolicy(retryPolicy)
            .concurrency(concurrency)
            .batchSize(batchSize)
            .pollInterval(pollInterval)
            .retention(retention)
            .settingsVersion(settingsVersion)
            .batchDeadline(batchDeadline)
            .listeningPollInterval(listeningPollInterval)
            .synchronousCommit(synchronousCommit)
            .startPaused(startPaused)
            .replaceable(replaceable)
            .deadLetterAutoRevive(deadLetterAutoRevive)
            .healthPolicy(healthPolicy)
            .laneBlocking(laneBlocking);
    }

    public static final class Builder {
        private Ordering ordering = Ordering.FIFO;
        private RetryPolicy retryPolicy = RetryPolicy.standard();
        private int concurrency = 4;
        private int batchSize = 10;
        private Duration pollInterval = Duration.ofMillis(250);
        private Retention retention = Retention.defaults();
        private int settingsVersion = 0;
        private Duration batchDeadline = DEFAULT_BATCH_DEADLINE;
        private Duration listeningPollInterval = DEFAULT_LISTENING_POLL_INTERVAL;
        private @Nullable Boolean synchronousCommit;
        private @Nullable Boolean startPaused;
        private boolean replaceable;
        private @Nullable DeadLetterAutoRevive deadLetterAutoRevive;
        private @Nullable TopicHealthPolicy healthPolicy;
        private LaneBlocking laneBlocking = LaneBlocking.NONE;

        public Builder ordering(Ordering ordering) {
            this.ordering = Objects.requireNonNull(ordering, "ordering");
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

        /** Retention per outcome, and optionally for dead letters (default {@link Retention#defaults()}). */
        public Builder retention(Retention retention) {
            this.retention = Objects.requireNonNull(retention, "retention");
            return this;
        }

        /** Shorthand for {@code retention(retention.withSucceeded(Duration.ofDays(days)))}. */
        public Builder succeededRetentionDays(int days) {
            this.retention = retention.withSucceeded(Duration.ofDays(days));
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

        /**
         * Idle poll interval while {@code LISTEN} is connected (default 2 s; never shorter than
         * {@link #pollInterval}).
         */
        public Builder listeningPollInterval(Duration listeningPollInterval) {
            this.listeningPollInterval = Objects.requireNonNull(listeningPollInterval, "listeningPollInterval");
            return this;
        }

        /**
         * Overrides Postgres {@code synchronous_commit} for this topic's Varde-owned queue operations
         * ({@code false} sets {@code synchronous_commit = off} locally per statement/transaction for higher
         * throughput at the cost of async WAL durability; {@code null} inherits the engine default).
         */
        public Builder synchronousCommit(@Nullable Boolean synchronousCommit) {
            this.synchronousCommit = synchronousCommit;
            return this;
        }

        /**
         * Controls whether a newly created {@code varde.topic} row is inserted paused so operators
         * explicitly resume it before workers start claiming. {@code null} inherits the engine-wide
         * {@link Varde.Builder#startNewTopicsPaused(boolean)} default; an explicit {@code true} or
         * {@code false} overrides it for this topic. Existing topics keep their persisted pause state.
         */
        public Builder startPaused(@Nullable Boolean startPaused) {
            this.startPaused = startPaused;
            return this;
        }

        /**
         * Declares that this topic uses {@link Insertion#REPLACE}, {@link Insertion#SUPERSEDE}, or
         * {@link Varde#cancelPending(String, String)} (default {@code false}). Its non-active tasks are then
         * indexed by key, so those operations find them without scanning, at the cost of an index entry per push.
         * A stored setting: bump {@link #settingsVersion} when changing it.
         */
        public Builder replaceable(boolean replaceable) {
            this.replaceable = replaceable;
            return this;
        }

        /**
         * Configures head-of-line blocking for {@link Ordering#SINGULAR} topics (default
         * {@link LaneBlocking#NONE}). Must remain {@link LaneBlocking#NONE} when ordering is
         * {@link Ordering#FIFO}. A stored setting: bump {@link #settingsVersion} when changing it.
         */
        public Builder laneBlocking(LaneBlocking laneBlocking) {
            this.laneBlocking = Objects.requireNonNull(laneBlocking, "laneBlocking");
            return this;
        }

        /**
         * Configures automatic revival of dead-lettered tasks after a delay, or {@code null} to disable it
         * (default {@code null}). A stored setting: bump {@link #settingsVersion} when changing it.
         */
        public Builder deadLetterAutoRevive(@Nullable DeadLetterAutoRevive deadLetterAutoRevive) {
            this.deadLetterAutoRevive = deadLetterAutoRevive;
            return this;
        }

        /**
         * Optional per-topic SLA health thresholds evaluated by {@link Varde#health()} (default {@code null}).
         * Local to this node and not stored in {@code varde.topic}.
         */
        public Builder healthPolicy(@Nullable TopicHealthPolicy healthPolicy) {
            this.healthPolicy = healthPolicy;
            return this;
        }

        public TopicOptions build() {
            return new TopicOptions(
                ordering,
                retryPolicy,
                concurrency,
                batchSize,
                pollInterval,
                retention,
                settingsVersion,
                batchDeadline,
                listeningPollInterval,
                synchronousCommit,
                startPaused,
                replaceable,
                deadLetterAutoRevive,
                healthPolicy,
                laneBlocking
            );
        }
    }
}
