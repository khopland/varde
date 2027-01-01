package io.github.khopland.varde;

import io.github.khopland.varde.extension.ClaimContext;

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
 *       unless the topic uses a {@link ClaimContext}, which always spans the whole batch.</li>
 *   <li>{@code batchDeadline}: how long a handler execution may run before its virtual thread is interrupted
 *       and failed, unless extended with {@link Task#extendDeadline(Duration)}. A deadline over two seconds may
 *       be noticed up to a quarter of a second late.</li>
 *   <li>{@code executionTimeout}: optional hard limit on one handler execution, which
 *       {@link Task#extendDeadline(Duration)} cannot move past. When it passes, the handler's virtual thread is
 *       interrupted and the attempt fails with a {@link TaskTimeoutException}, which the topic's {@link RetryPolicy}
 *       classifies like any other failure. {@code null} (the default) leaves only {@code batchDeadline}. Not stored
 *       in {@code varde.topic}.</li>
 *   <li>{@code batchWait}: how long a task may wait for others, so that one call to the database handles more of them.
 *       Zero by default. See {@link Builder#batchWait(Duration)}.</li>
 *   <li>{@code pollInterval} / {@code listeningPollInterval}: how long the topic is idle before its node looks for
 *       tasks again, with one statement for all idle topics that are due. While this node's {@code LISTEN} connection is up, pushes, completions, admin actions and
 *       housekeeping on any node wake workers directly, so an idle topic is only polled every
 *       {@code max(pollInterval, listeningPollInterval)} as a safety net. Pushes made directly via SQL
 *       (e.g. CDC triggers) or through {@code varde.on(connection)} without {@code afterCommit()} do not
 *       notify, so topics fed that way should set {@code listeningPollInterval} to their {@code pollInterval}.</li>
 *   <li>{@code retention}: how long finished tasks (outcome and payload, for replay) are kept, per outcome,
 *       and optionally how long dead letters are kept. See {@link Retention}.</li>
 *   <li>{@code replaceable}: whether pushes use {@link Insertion#REPLACE} or {@link Insertion#REPLACE_WAITING} or the
 *       topic's waiting tasks are cancelled by key ({@link Varde#cancelPending(String, String)}), or its tasks wait for
 *       {@link Decision#waitFor signals}. A replaceable topic indexes its tasks by key, which costs each push an index entry.
 *       On any other topic, {@code cancelPending} scans the topic's tasks, and the others are refused. Stored in {@code varde.topic}.</li>
 *   <li>{@code laneBlocking}: head-of-line blocking policy for {@link Ordering#SINGULAR} topics when a task for an
 *       identifier is dead-lettered (and optionally suspended). Must be {@link LaneBlocking#NONE} for
 *       {@link Ordering#FIFO} topics. Stored in {@code varde.topic}.</li>
 *   <li>{@code maxConcurrencyPerKey}: for {@link Ordering#FAIR} topics, the most tasks of one fairness key that run
 *       at once across the cluster ({@code null}: no limit). Stored in {@code varde.topic}.</li>
 *   <li>{@code onDeadLetter}: the topic that gets a follow-up task for each task of this one that becomes a dead letter
 *       ({@code null}: none). See {@link Builder#onDeadLetter(TopicRef)}. Stored in {@code varde.topic}.</li>
 *   <li>{@code settingsVersion}: monotonic version for stored topic settings in {@code varde.topic}.
 *       Bump this whenever changing persisted settings (ordering, laneBlocking, maxConcurrencyPerKey, replaceable, onDeadLetter,
 *       retry policy or retention) so newer nodes upgrade the row while restarting older nodes never overwrite it.</li>
 *   <li>{@code synchronousCommit}: optional per-topic override for Postgres {@code synchronous_commit} on
 *       Varde-owned transactions and auto-commit queue operations ({@code null} inherits
 *       {@link Varde.Builder#synchronousCommit(boolean)}).</li>
 * </ul>
 */
public final class TopicOptions {

    public static final Duration DEFAULT_BATCH_DEADLINE = Duration.ofMinutes(30);
    public static final Duration DEFAULT_LISTENING_POLL_INTERVAL = Duration.ofSeconds(15);
    private static final Duration MAX_BATCH_WAIT = Duration.ofSeconds(30);

    private final Ordering ordering;
    private final RetryPolicy retryPolicy;
    private final int concurrency;
    private final int batchSize;
    private final Duration pollInterval;
    private final Retention retention;
    private final int settingsVersion;
    private final Duration batchDeadline;
    private final Duration listeningPollInterval;
    private final @Nullable Boolean synchronousCommit;
    private final @Nullable Boolean startPaused;
    private final boolean replaceable;
    private final LaneBlocking laneBlocking;
    private final @Nullable Integer maxConcurrencyPerKey;
    private final @Nullable Duration executionTimeout;
    private final Duration batchWait;
    private final @Nullable TopicRef<?> onDeadLetter;

    TopicOptions(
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
        LaneBlocking laneBlocking,
        @Nullable Integer maxConcurrencyPerKey,
        @Nullable Duration executionTimeout,
        Duration batchWait,
        @Nullable TopicRef<?> onDeadLetter
    ) {
        this.ordering = Objects.requireNonNull(ordering, "ordering");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
        this.retention = Objects.requireNonNull(retention, "retention");
        this.laneBlocking = Objects.requireNonNull(laneBlocking, "laneBlocking");
        if (laneBlocking != LaneBlocking.NONE && ordering != Ordering.SINGULAR) {
            throw new IllegalArgumentException(
                "laneBlocking=" + laneBlocking + " requires Ordering.SINGULAR (got " + ordering + ")");
        }
        if (maxConcurrencyPerKey != null) {
            if (ordering != Ordering.FAIR) {
                throw new IllegalArgumentException(
                    "maxConcurrencyPerKey requires Ordering.FAIR (got " + ordering + ")");
            }
            Checks.atLeast(1, maxConcurrencyPerKey, "maxConcurrencyPerKey");
        }
        Checks.atLeast(1, concurrency, "concurrency");
        Checks.atLeast(1, batchSize, "batchSize");
        Checks.atLeast(0, settingsVersion, "settingsVersion");
        this.concurrency = concurrency;
        this.batchSize = batchSize;
        this.settingsVersion = settingsVersion;
        this.pollInterval = Checks.positive(pollInterval, "pollInterval");
        this.batchDeadline = Checks.positive(batchDeadline, "batchDeadline");
        this.listeningPollInterval = Checks.positive(listeningPollInterval, "listeningPollInterval");
        this.synchronousCommit = synchronousCommit;
        this.startPaused = startPaused;
        this.replaceable = replaceable;
        this.maxConcurrencyPerKey = maxConcurrencyPerKey;
        this.executionTimeout = executionTimeout == null ? null : Checks.positive(executionTimeout, "executionTimeout");
        this.batchWait = Objects.requireNonNull(batchWait, "batchWait");
        if (batchWait.isNegative() || batchWait.compareTo(MAX_BATCH_WAIT) > 0) {
            throw new IllegalArgumentException("batchWait must be between 0 and " + MAX_BATCH_WAIT.toSeconds() + " seconds, got " + batchWait);
        }
        this.onDeadLetter = onDeadLetter;
    }

    public Duration batchWait() {
        return batchWait;
    }

    public Ordering ordering() {
        return ordering;
    }

    public RetryPolicy retryPolicy() {
        return retryPolicy;
    }

    public int concurrency() {
        return concurrency;
    }

    public int batchSize() {
        return batchSize;
    }

    public Duration pollInterval() {
        return pollInterval;
    }

    public Retention retention() {
        return retention;
    }

    public int settingsVersion() {
        return settingsVersion;
    }

    public Duration batchDeadline() {
        return batchDeadline;
    }

    public Duration listeningPollInterval() {
        return listeningPollInterval;
    }

    public @Nullable Boolean synchronousCommit() {
        return synchronousCommit;
    }

    public @Nullable Boolean startPaused() {
        return startPaused;
    }

    public boolean replaceable() {
        return replaceable;
    }

    public LaneBlocking laneBlocking() {
        return laneBlocking;
    }

    public @Nullable Integer maxConcurrencyPerKey() {
        return maxConcurrencyPerKey;
    }

    public @Nullable Duration executionTimeout() {
        return executionTimeout;
    }

    public @Nullable TopicRef<?> onDeadLetter() {
        return onDeadLetter;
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
            .laneBlocking(laneBlocking)
            .maxConcurrencyPerKey(maxConcurrencyPerKey)
            .executionTimeout(executionTimeout)
            .batchWait(batchWait)
            .onDeadLetter(onDeadLetter);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof TopicOptions other
            && concurrency == other.concurrency
            && batchSize == other.batchSize
            && settingsVersion == other.settingsVersion
            && replaceable == other.replaceable
            && ordering == other.ordering
            && retryPolicy.equals(other.retryPolicy)
            && pollInterval.equals(other.pollInterval)
            && retention.equals(other.retention)
            && batchDeadline.equals(other.batchDeadline)
            && listeningPollInterval.equals(other.listeningPollInterval)
            && Objects.equals(synchronousCommit, other.synchronousCommit)
            && Objects.equals(startPaused, other.startPaused)
            && laneBlocking == other.laneBlocking
            && Objects.equals(maxConcurrencyPerKey, other.maxConcurrencyPerKey)
            && Objects.equals(executionTimeout, other.executionTimeout)
            && batchWait.equals(other.batchWait)
            && Objects.equals(onDeadLetter, other.onDeadLetter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            ordering, retryPolicy, concurrency, batchSize, pollInterval, retention, settingsVersion,
            batchDeadline, listeningPollInterval, synchronousCommit, startPaused, replaceable,
            laneBlocking, maxConcurrencyPerKey, executionTimeout, batchWait, onDeadLetter
        );
    }

    @Override
    public String toString() {
        return "TopicOptions["
            + "ordering=" + ordering
            + ", retryPolicy=" + retryPolicy
            + ", concurrency=" + concurrency
            + ", batchSize=" + batchSize
            + ", pollInterval=" + pollInterval
            + ", retention=" + retention
            + ", settingsVersion=" + settingsVersion
            + ", batchDeadline=" + batchDeadline
            + ", listeningPollInterval=" + listeningPollInterval
            + ", synchronousCommit=" + synchronousCommit
            + ", startPaused=" + startPaused
            + ", replaceable=" + replaceable
            + ", laneBlocking=" + laneBlocking
            + ", maxConcurrencyPerKey=" + maxConcurrencyPerKey
            + ", executionTimeout=" + executionTimeout
            + ", batchWait=" + batchWait
            + ", onDeadLetter=" + (onDeadLetter == null ? null : onDeadLetter.name())
            + ']';
    }

    public static final class Builder {
        private Ordering ordering = Ordering.FIFO;
        private RetryPolicy retryPolicy = RetryPolicy.standard();
        private int concurrency = 16;
        private int batchSize = 10;
        private Duration pollInterval = Duration.ofMillis(250);
        private Retention retention = Retention.defaults();
        private int settingsVersion = 0;
        private Duration batchDeadline = DEFAULT_BATCH_DEADLINE;
        private Duration listeningPollInterval = DEFAULT_LISTENING_POLL_INTERVAL;
        private @Nullable Boolean synchronousCommit;
        private @Nullable Boolean startPaused;
        private boolean replaceable;
        private LaneBlocking laneBlocking = LaneBlocking.NONE;
        private @Nullable Integer maxConcurrencyPerKey;
        private @Nullable Duration executionTimeout;
        private Duration batchWait = Duration.ZERO;
        private @Nullable TopicRef<?> onDeadLetter;

        public Builder ordering(Ordering ordering) {
            this.ordering = Objects.requireNonNull(ordering, "ordering");
            return this;
        }

        public Builder retryPolicy(RetryPolicy retryPolicy) {
            this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
            return this;
        }

        /**
         * The most tasks of the topic that run at once on each node (default 16), or with a {@link BatchHandler} the most
         * batches. An operator can change it while nodes run, with {@link TopicAdmin#setConcurrency(int)}.
         */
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
         * Idle poll interval while {@code LISTEN} is connected (default 15 s; never shorter than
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
         * Declares that this topic uses {@link Insertion#REPLACE}, {@link Insertion#REPLACE_WAITING}, or
         * {@link Varde#cancelPending(String, String)}, or {@link Decision#waitFor signals} (default {@code false}). Its tasks are
         * then indexed by key, so those operations find them without scanning, at the cost of an index entry per push.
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
         * For {@link Ordering#FAIR} topics: the most tasks of one fairness key ({@link TaskDraft.Builder#fairnessKey})
         * that run at once across all nodes, or {@code null} for no limit (default). A stored setting: bump
         * {@link #settingsVersion} when changing it.
         */
        public Builder maxConcurrencyPerKey(@Nullable Integer maxConcurrencyPerKey) {
            this.maxConcurrencyPerKey = maxConcurrencyPerKey;
            return this;
        }

        /**
         * A hard limit on how long one handler execution may run, or {@code null} for none (default). Unlike
         * {@link #batchDeadline}, a handler cannot extend it with {@link Task#extendDeadline(Duration)}. When it passes,
         * the handler's virtual thread is interrupted and the attempt fails with a {@link TaskTimeoutException}, which
         * the topic's {@link RetryPolicy} classifies: retried, or dead-lettered once the attempts are used up. A timeout
         * over two seconds may be noticed up to a quarter of a second late, and a handler that ignores the interrupt
         * runs on until it returns.
         */
        public Builder executionTimeout(@Nullable Duration executionTimeout) {
            this.executionTimeout = executionTimeout;
            return this;
        }

        /**
         * How long a task may wait for others, so that one call to the database handles more of them and each costs it less
         * (default zero, at most 30 seconds). A node that pushes a task tells of it once {@link #batchSize} of them have
         * gathered, or after this time. A task that has finished waits as long for the others of its claim before it is
         * committed. If the node dies meanwhile it runs again, and on a {@link Ordering#SINGULAR} topic the next task of its key
         * waits too. A task with a {@link TaskDraft.Builder#priority} above 0 waits for neither. Nodes that only push need this
         * option as well, since it is they who wait.
         */
        public Builder batchWait(Duration batchWait) {
            this.batchWait = Objects.requireNonNull(batchWait, "batchWait");
            return this;
        }

        /**
         * Pushes a follow-up task to {@code topic} for each task of this topic that becomes a dead letter, so that its handler
         * can undo what came before, or tell someone. {@code null}, the default, pushes none.
         *
         * {@snippet :
         * options.onDeadLetter(CHECKOUT_FAILED)
         * }
         *
         * <p>It is pushed once for each dead letter, in the transaction that makes it one, whatever the reason: the attempts are used
         * up, the handler asked for it, the payload can't be read, or every node that ran the task died. A task that is revived and
         * becomes a dead letter again gets another.
         *
         * <p>The follow-up has the identifier, payload, headers and fairness key of the dead letter, whose id is its
         * {@link Task#parentId()}. So {@code topic} has the payload type of this topic, or is {@linkplain TopicRef#keyOnly key-only}.
         * It belongs to no batch.
         *
         * <p>A stored setting: bump {@link #settingsVersion} when changing it. Dead letters from before the change get no follow-up.
         */
        public Builder onDeadLetter(@Nullable TopicRef<?> topic) {
            this.onDeadLetter = topic;
            return this;
        }

        public TopicOptions build() {
            return new TopicOptions(ordering, retryPolicy, concurrency, batchSize, pollInterval, retention, settingsVersion,
                batchDeadline, listeningPollInterval, synchronousCommit, startPaused, replaceable, laneBlocking,
                maxConcurrencyPerKey, executionTimeout, batchWait, onDeadLetter);
        }
    }
}
