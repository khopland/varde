package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Administrative and inspection operations with typed {@link TopicRef} overloads.
 *
 * <p>Every mutation comes in two forms: by explicit task ids, and by a bounded {@link Selector} (one topic plus
 * optional filters and a required {@link Selector#limit() limit}). A selector call is one SQL statement that
 * touches at most {@code limit} rows, so a large incident is handled by calling it in a loop until it returns
 * {@code 0}:
 *
 * <pre>{@code
 * Selector sel = Selector.builder(ORDERS).errorContains("Connection refused").limit(1_000).build();
 * while (admin.reviveDeadLetters(sel) > 0) { }
 * }</pre>
 */
public interface VardeAdmin {

    /**
     * Returns a view of this {@code VardeAdmin} that attributes mutating operations to {@code actor}
     * in {@link VardeAdminObserver.Event#actor()}. Passing {@code null} falls back to
     * {@link Varde.Builder#adminActorResolver(java.util.function.Supplier)}.
     */
    default VardeAdmin withActor(@Nullable String actor) {
        return this;
    }

    TopicStats stats(TopicRef<?> topic);

    TopicStats stats(String topic);

    List<DeadLetterTask> deadLetters(TopicRef<?> topic, int limit);

    List<DeadLetterTask> deadLetters(String topic, int limit);

    /**
     * Lists one page of a topic's dead letters in ascending task-id order. Pass {@code 0} as {@code afterTaskId}
     * for the first page, then the last returned {@link DeadLetterTask#taskId()} for the next.
     */
    List<DeadLetterTask> deadLetters(TopicRef<?> topic, long afterTaskId, int limit);

    List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit);

    /**
     * Moves dead letters back to the ready queue with fresh retry attempts and wakes the topic's
     * workers on every node. Returns the number revived.
     */
    int reviveDeadLetters(long... taskIds);

    /**
     * Revives up to {@link Selector#limit()} dead letters matching {@code selector} (lowest task id first), exactly
     * like {@link #reviveDeadLetters(long...)}. Revived tasks leave the dead-letter table, so call this in a loop
     * until it returns {@code 0}. Accepts {@link Selector#identifier() identifier}, created, dead and
     * {@link Selector#errorContains() error} filters.
     */
    int reviveDeadLetters(Selector selector);

    /**
     * Replaces a dead-lettered task's payload (validated with the topic's {@link PayloadCodec})
     * and revives it into the ready queue with fresh retry attempts.
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter of {@code topic}
     */
    <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload);

    /**
     * Discards dead letters into {@code varde.task_outcome} with outcome {@link Outcome#DISCARDED}, keeping
     * the last error. This unblocks a {@link Ordering#SINGULAR} key held by
     * {@link TopicOptions.Builder#blockLaneOnDeadLetter(boolean)} on every node without re-running the task.
     * The dead letter's payload copy is deleted, so a discarded task can only be {@linkplain #replay replayed}
     * while its original {@code task_body} partition is still retained.
     */
    int discardDeadLetters(long... taskIds);

    /**
     * Discards up to {@link Selector#limit()} dead letters matching {@code selector} (lowest task id first), exactly
     * like {@link #discardDeadLetters(long...)}. Loop until it returns {@code 0}. Accepts the same filters as
     * {@link #reviveDeadLetters(Selector)}.
     */
    int discardDeadLetters(Selector selector);

    /** Promotes scheduled or retrying tasks immediately to ready state and wakes workers on every node. */
    int runNow(long... taskIds);

    /**
     * Promotes up to {@link Selector#limit()} scheduled tasks matching {@code selector}, exactly like
     * {@link #runNow(long...)}. Loop until it returns {@code 0}. Accepts identifier, created and state filters.
     */
    int runNow(Selector selector);

    /**
     * Cancels tasks: ready and scheduled tasks finish with outcome {@link Outcome#CANCELLED}; active tasks get a
     * cancel request (see {@link Task#isCancelRequested()}) and finish when their handler returns.
     */
    int cancel(long... taskIds);

    /**
     * Cancels up to {@link Selector#limit()} tasks matching {@code selector}, exactly like {@link #cancel(long...)}.
     * Active tasks that already have a cancel request are not matched again, so a loop until {@code 0} terminates.
     * Accepts identifier, created and state filters.
     */
    int cancel(Selector selector);

    /**
     * Moves ready or scheduled tasks to run at {@code runAt} in the future: they become scheduled, and the
     * housekeeper is woken so it promotes them when due even if that is earlier than it planned to wake. A
     * {@code runAt} at or before the database's current time is exactly {@link #runNow(long...)} (scheduled tasks
     * become ready and workers on every node wake; ready tasks are already runnable and are not counted). Active
     * tasks are never touched, and the claim counter and retry state are kept.
     *
     * <p>On a {@link Ordering#SINGULAR} topic a task that has already been claimed (a retry) keeps its key's place in
     * line while it waits, exactly like a retry backoff. A never-claimed task behaves as if it had been pushed with
     * a delay: later tasks for the same key may run before it.
     */
    int reschedule(Instant runAt, long... taskIds);

    /**
     * Reschedules up to {@link Selector#limit()} ready or scheduled tasks matching {@code selector}, exactly like
     * {@link #reschedule(Instant, long...)}. Tasks already scheduled at {@code runAt} are not matched again, so a loop
     * until {@code 0} terminates as long as every call passes the same {@code runAt} (compute it once, outside the
     * loop). Accepts identifier, created and state filters.
     */
    int reschedule(Selector selector, Instant runAt);

    /**
     * Changes the priority of ready or scheduled tasks on {@link Ordering#FIFO} topics (higher runs first, in the
     * range of {@link TaskDraft.Builder#priority(int)}). Tasks on {@link Ordering#SINGULAR} topics are left alone
     * and not counted: their per-key order is {@code (priority, task id)}, and changing it under a running claim
     * could let a later task for a key overtake an earlier one.
     */
    int reprioritize(int priority, long... taskIds);

    /**
     * Reprioritizes up to {@link Selector#limit()} ready or scheduled tasks matching {@code selector}, exactly like
     * {@link #reprioritize(int, long...)}. Tasks already at {@code priority} are not matched again, so a loop until
     * {@code 0} terminates.
     *
     * @throws IllegalArgumentException if the topic is {@link Ordering#SINGULAR}
     */
    int reprioritize(Selector selector, int priority);

    /** Pauses claiming for a topic cluster-wide; returns false if already paused or unknown. */
    boolean pause(TopicRef<?> topic);

    boolean pause(String topic);

    /** Resumes claiming for a paused topic cluster-wide and wakes workers; returns false if not paused. */
    boolean resume(TopicRef<?> topic);

    boolean resume(String topic);

    /**
     * Permanently deletes a retired or renamed topic: its {@code varde.topic} row, its dead letters, and its
     * completed outcomes together with the {@code task_body} rows they point to.
     *
     * <p>The call is strict. It throws {@link VardeException} and changes nothing when
     * <ul>
     *   <li>this node registers the topic (as a worker, producer-only or settings-owning topic),</li>
     *   <li>the topic still has ready, scheduled or active tasks in {@code varde.run_queue} (cancel or let them
     *       finish first), or</li>
     *   <li>a {@code varde-recurring} schedule (paused or not) targets the topic.</li>
     * </ul>
     *
     * <p>Postgres does not record which topics other nodes register or push to, so this check is local. Delete a
     * topic only after every node that consumes or produces it has been redeployed without it: a node that still
     * has the topic cached would otherwise keep pushing to the deleted topic id, and those tasks are never claimed
     * or shown. Pushing to or registering the same name afterwards creates a new topic with a new id.
     *
     * <p>The topic row and its dead letters are deleted in one transaction, so the topic disappears from
     * {@link #topics()}, {@link #queueSnapshots()} and {@code varde.task_view} atomically. Outcomes and their task
     * bodies are then deleted in bounded batches, one transaction per batch. If that cleanup is interrupted, the
     * remaining rows are unreachable and age out with their daily partitions. Payload bodies not referenced by
     * any outcome or dead letter (for example the original body of a revived task) also age out with their
     * partition. Topic ids are never reused.
     *
     * @return what was deleted, or empty if no topic has this name
     * @throws TopicInUseException if the topic is still in use
     */
    Optional<DeletedTopic> deleteTopic(TopicRef<?> topic);

    Optional<DeletedTopic> deleteTopic(String topic);

    Optional<Long> replay(long taskId, Instant completedAt);

    /**
     * Replays up to {@link Selector#limit()} finished tasks matching {@code selector} (lowest task id above
     * {@link Selector#afterTaskId()} first), exactly like {@link #replay(long, Instant)}. Outcomes stay in
     * {@code varde.task_outcome} after a replay, so page with {@link ReplayResult#lastTaskId()}, and bound the
     * selection with {@link Selector.Builder#completedBetween(Instant, Instant) completedBetween(from, to)} so the
     * replayed tasks' own outcomes (which have higher task ids) are not picked up by later pages:
     *
     * <pre>{@code
     * Selector sel = Selector.builder(topic).completedBetween(from, to).limit(1_000).build();
     * for (ReplayResult r = admin.replay(sel); r.replayed() > 0; r = admin.replay(sel.withAfterTaskId(r.lastTaskId()))) { }
     * }</pre>
     *
     * Accepts identifier, created, completed, {@link Selector#outcome() outcome} and error filters. Outcomes whose
     * {@code task_body} partition has already been dropped cannot be replayed and are skipped.
     */
    ReplayResult replay(Selector selector);

    List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit);

    List<CompletedTask> recentOutcomes(String topic, int limit);

    /**
     * Lists one page of a topic's finished tasks with {@code from <= completedAt < to}, newest first.
     *
     * <p>Pass {@code null} as {@code before} for the first page, then {@link OutcomeCursor#of(CompletedTask)} of the
     * last returned row for the next. A {@code null} {@code outcome} lists every outcome. Only outcomes still within
     * their topic's retention (and the outcome partitions' retention) are returned.
     *
     * @throws IllegalArgumentException if {@code from} is after {@code to} or {@code limit < 1}
     */
    List<CompletedTask> outcomes(
        TopicRef<?> topic,
        Instant from,
        Instant to,
        @Nullable Outcome outcome,
        @Nullable OutcomeCursor before,
        int limit
    );

    List<CompletedTask> outcomes(
        String topic,
        Instant from,
        Instant to,
        @Nullable Outcome outcome,
        @Nullable OutcomeCursor before,
        int limit
    );

    /**
     * Counts a topic's finished tasks by outcome with {@code from <= completedAt < to}. Every {@link Outcome} is
     * present in the result, with zero when none occurred. An unknown topic counts as all zero.
     */
    OutcomeCounts outcomeCounts(TopicRef<?> topic, Instant from, Instant to);

    OutcomeCounts outcomeCounts(String topic, Instant from, Instant to);

    /**
     * Counts finished tasks by outcome for every topic with {@code from <= completedAt < to}, ordered by topic name.
     * Topics with no outcomes in the window are left out.
     */
    List<OutcomeCounts> outcomeCounts(Instant from, Instant to);

    /** Looks up a task by id across active/ready/scheduled queue, dead letters, and outcomes. */
    Optional<TaskSummary> find(long taskId);

    /** Progress and counts of a fan-in batch ({@link Varde#pushBatch}), or empty if unknown or already pruned. */
    Optional<BatchInfo> batch(long batchId);

    /**
     * The failed attempts recorded for a task, newest first: the latest 20 per task. Kept while the task
     * is queued or dead-lettered, and for the topic's retention after it finishes. A revived dead letter
     * gets a new task id; its earlier history stays under the old id.
     */
    List<AttemptError> attemptErrors(long taskId);

    /** How a failed attempt was decided. */
    enum AttemptKind {
        /** A retry that counted against the retry budget (it may have exhausted it and dead-lettered the task). */
        RETRY,
        /** A retry that did not count against the budget. */
        UNCOUNTED_RETRY,
        /** The handler asked for a dead letter directly. */
        DEAD_LETTER;

        public static AttemptKind fromCode(short code) {
            return switch (code) {
                case 0 -> RETRY;
                case 1 -> UNCOUNTED_RETRY;
                case 2 -> DEAD_LETTER;
                default -> throw new IllegalArgumentException("Unknown attempt kind: " + code);
            };
        }
    }

    /**
     * One failed attempt. {@code attempt} is the claim token of the failed run; {@code node} is null when the
     * node row has since been pruned.
     */
    record AttemptError(int attempt, Instant failedAt, @Nullable String node, AttemptKind kind, @Nullable String error) {}

    /** Searches tasks across every topic by exact identifier, newest task id first. */
    List<TaskSummary> searchByIdentifier(String identifier, int limit);

    /** Lists all topics registered in the store, including pause state and whether this node processes them. */
    List<TopicInfo> topics();

    /** Lists registered worker nodes (active and recently stopped) ordered by id descending. */
    List<NodeInfo> nodes();

    /** Lists currently active tasks on a topic, including progress and cancel-request state. */
    List<ActiveTaskInfo> activeTasks(TopicRef<?> topic, int limit);

    List<ActiveTaskInfo> activeTasks(String topic, int limit);

    /**
     * Lists one page of a topic's queued tasks (ready, scheduled and active) in ascending task-id order.
     * Pass {@code 0} as {@code afterTaskId} for the first page, then the last returned
     * {@link QueuedTask#taskId()} for the next. A {@code null} state lists every state.
     */
    List<QueuedTask> queuedTasks(TopicRef<?> topic, @Nullable QueueState state, long afterTaskId, int limit);

    List<QueuedTask> queuedTasks(String topic, @Nullable QueueState state, long afterTaskId, int limit);

    /** Single-query queue depth and oldest-task age snapshot for every topic in the store. */
    List<TopicQueueSnapshot> queueSnapshots();

    /**
     * Size, estimated bloat and validity of every {@code varde.run_queue} index, from catalog statistics
     * (cheap: no index scan). Bloat is an estimate from the entry count at the last vacuum or analyze and
     * the average key width; it reads 0 for an index that has never been vacuumed or analyzed.
     */
    List<IndexStats> indexStats();

    /**
     * One {@code run_queue} index. {@code estimatedBloat} is the estimated dead-space fraction (0..1);
     * {@code valid} is false while a concurrent build or rebuild is incomplete or after one failed.
     */
    record IndexStats(String name, long sizeBytes, double estimatedBloat, boolean valid) {}

    /**
     * Sets or updates a cluster-wide live rate-limit override for {@code topic} (or a shared {@code RateLimit}
     * name). Nodes running a {@code RateLimit} with {@code syncFromDatabase()} pick up the override automatically.
     */
    default RateLimitOverride setRateLimit(TopicRef<?> topic, int permits, Duration per, int burst) {
        return setRateLimit(Objects.requireNonNull(topic, "topic").name(), permits, per, burst);
    }

    default RateLimitOverride setRateLimit(String topic, int permits, Duration per, int burst) {
        throw new UnsupportedOperationException("setRateLimit is not supported by this VardeAdmin implementation");
    }

    /** Clears the live rate-limit override for {@code topic}, reverting nodes to their code-configured default. */
    default boolean clearRateLimit(TopicRef<?> topic) {
        return clearRateLimit(Objects.requireNonNull(topic, "topic").name());
    }

    default boolean clearRateLimit(String topic) {
        return false;
    }

    /** Lists all persisted cluster-wide rate-limit overrides, ordered by topic name. */
    default List<RateLimitOverride> rateLimits() {
        return List.of();
    }

    /**
     * Dry-run count of all tasks matching {@code selector} in {@code scope}, ignoring {@link Selector#limit()}.
     * Validates that {@code selector} only uses filters applicable to {@code scope}.
     */
    long count(SelectorScope scope, Selector selector);

    /**
     * Dry-run preview of up to {@link Selector#limit()} tasks matching {@code selector} in {@code scope},
     * ordered by ascending task id. Validates that {@code selector} only uses filters applicable to {@code scope}.
     */
    List<TaskSummary> preview(SelectorScope scope, Selector selector);

    /**
     * Returns the lineage tree (root and all descendants, ordered by ascending task id) containing {@code taskId},
     * up to 1,000 tasks. Returns an empty list if {@code taskId} is unknown or already pruned.
     */
    List<TaskSummary> lineage(long taskId);

    /**
     * Returns up to {@code limit} tasks in the lineage tree containing {@code taskId}, ordered by ascending task id.
     */
    List<TaskSummary> lineage(long taskId, int limit);

    /** Which table a {@link Selector} targets during dry-run {@link #count} and {@link #preview} calls. */
    enum SelectorScope {
        /** Ready, active, and scheduled tasks in {@code varde.run_queue}. */
        QUEUE,
        /** Dead-lettered tasks in {@code varde.dead_letter}. */
        DEAD_LETTER,
        /** Replayable finished tasks in {@code varde.task_outcome} whose {@code task_body} is still retained. */
        OUTCOME
    }

    /** One persisted live rate-limit override from {@code varde.topic_rate_limit}. */
    record RateLimitOverride(String topic, int permits, Duration per, int burst, Instant updatedAt) {}

    record TopicStats(long ready, long active, long scheduled, long deadLetter) {}

    /** Result of {@link #deleteTopic(String)}: the deleted topic and how many rows went with it. */
    record DeletedTopic(String topic, long deadLetters, long outcomes) {}

    /** Thrown by {@link #deleteTopic(String)} when the topic is still in use; nothing was changed. */
    final class TopicInUseException extends VardeException {

        private static final long serialVersionUID = 1L;

        public TopicInUseException(String message) {
            super(message);
        }
    }

    /**
     * Result of {@link #replay(Selector)}: how many tasks were replayed, and the highest original task id replayed
     * (the cursor for the next page, or {@link Selector#afterTaskId()} when nothing matched).
     */
    record ReplayResult(int replayed, long lastTaskId) {}

    /**
     * Bounded selection of one topic's tasks for the bulk {@link VardeAdmin} mutations.
     *
     * <p>Lower time bounds ({@code ...After}) are inclusive and upper bounds ({@code ...Before}) exclusive. Each
     * operation accepts only the filters that apply to the rows it touches and rejects the rest with
     * {@link IllegalArgumentException}, so a filter is never silently ignored:
     *
     * <table>
     *   <caption>Filters per operation</caption>
     *   <tr><th>Operation</th><th>Filters</th></tr>
     *   <tr><td>{@code cancel}, {@code runNow}, {@code reschedule}, {@code reprioritize}</td>
     *       <td>identifier, created, state</td></tr>
     *   <tr><td>{@code reviveDeadLetters}, {@code discardDeadLetters}</td>
     *       <td>identifier, created, dead, errorContains</td></tr>
     *   <tr><td>{@code replay}</td><td>identifier, created, completed, outcome, errorContains, afterTaskId</td></tr>
     * </table>
     *
     * @param topic           topic name (required)
     * @param identifier      exact task identifier, or {@code null} for any
     * @param state           queue state of {@code run_queue} rows, or {@code null} for any the operation touches
     * @param createdAfter    inclusive lower bound on the task's creation time
     * @param createdBefore   exclusive upper bound on the task's creation time
     * @param deadAfter       inclusive lower bound on when the task was dead-lettered
     * @param deadBefore      exclusive upper bound on when the task was dead-lettered
     * @param completedAfter  inclusive lower bound on when the task finished
     * @param completedBefore exclusive upper bound on when the task finished
     * @param errorContains   case-sensitive substring of the last error
     * @param outcome         finished-task outcome
     * @param afterTaskId     only tasks with a larger task id (keyset cursor for {@link #replay(Selector)})
     * @param limit           maximum rows one call touches, {@code 1..}{@value #MAX_LIMIT}
     */
    record Selector(
        String topic,
        @Nullable String identifier,
        @Nullable QueueState state,
        @Nullable Instant createdAfter,
        @Nullable Instant createdBefore,
        @Nullable Instant deadAfter,
        @Nullable Instant deadBefore,
        @Nullable Instant completedAfter,
        @Nullable Instant completedBefore,
        @Nullable String errorContains,
        @Nullable Outcome outcome,
        long afterTaskId,
        int limit
    ) {
        /** Upper bound on {@link #limit()}, so every bulk statement stays short. */
        public static final int MAX_LIMIT = 10_000;

        public Selector {
            java.util.Objects.requireNonNull(topic, "topic");
            if (limit < 1 || limit > MAX_LIMIT) {
                throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT + ": " + limit);
            }
            if (errorContains != null && errorContains.isEmpty()) {
                throw new IllegalArgumentException("errorContains must not be empty");
            }
        }

        public static Builder builder(String topic) {
            return new Builder(java.util.Objects.requireNonNull(topic, "topic"));
        }

        public static Builder builder(TopicRef<?> topic) {
            return builder(java.util.Objects.requireNonNull(topic, "topic").name());
        }

        /** This selector with a new {@link #afterTaskId()} cursor. */
        public Selector withAfterTaskId(long taskId) {
            return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, outcome, taskId, limit);
        }

        /** Builder for {@link Selector}; {@link #limit(int)} is required. */
        public static final class Builder {
            private final String topic;
            private @Nullable String identifier;
            private @Nullable QueueState state;
            private @Nullable Instant createdAfter;
            private @Nullable Instant createdBefore;
            private @Nullable Instant deadAfter;
            private @Nullable Instant deadBefore;
            private @Nullable Instant completedAfter;
            private @Nullable Instant completedBefore;
            private @Nullable String errorContains;
            private @Nullable Outcome outcome;
            private long afterTaskId;
            private int limit;

            private Builder(String topic) {
                this.topic = topic;
            }

            public Builder identifier(@Nullable String identifier) {
                this.identifier = identifier;
                return this;
            }

            public Builder state(@Nullable QueueState state) {
                this.state = state;
                return this;
            }

            public Builder createdAfter(@Nullable Instant createdAfter) {
                this.createdAfter = createdAfter;
                return this;
            }

            public Builder createdBefore(@Nullable Instant createdBefore) {
                this.createdBefore = createdBefore;
                return this;
            }

            public Builder deadAfter(@Nullable Instant deadAfter) {
                this.deadAfter = deadAfter;
                return this;
            }

            public Builder deadBefore(@Nullable Instant deadBefore) {
                this.deadBefore = deadBefore;
                return this;
            }

            /** Tasks that finished in {@code [from, to)}; either bound may be {@code null}. */
            public Builder completedBetween(@Nullable Instant from, @Nullable Instant to) {
                this.completedAfter = from;
                this.completedBefore = to;
                return this;
            }

            public Builder errorContains(@Nullable String errorContains) {
                this.errorContains = errorContains;
                return this;
            }

            public Builder outcome(@Nullable Outcome outcome) {
                this.outcome = outcome;
                return this;
            }

            public Builder afterTaskId(long afterTaskId) {
                this.afterTaskId = afterTaskId;
                return this;
            }

            /** Maximum rows one call touches, {@code 1..}{@value Selector#MAX_LIMIT}. */
            public Builder limit(int limit) {
                this.limit = limit;
                return this;
            }

            public Selector build() {
                return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                    completedAfter, completedBefore, errorContains, outcome, afterTaskId, limit);
            }
        }
    }

    /** Point-in-time queue counts and SLA ages for one topic. */
    record TopicQueueSnapshot(
        String topic,
        long ready,
        long active,
        long scheduled,
        long deadLetter,
        long failing,
        @Nullable Instant oldestReadyAt,
        @Nullable Instant oldestFailingAt,
        Instant takenAt
    ) {}

    /** Unified task inspection view across queue, dead letters, and completed outcomes. */
    record TaskSummary(
        long taskId,
        String topic,
        String identifier,
        String state,
        int claims,
        int failures,
        @Nullable Long parentId,
        @Nullable Long rootId,
        Instant createdAt,
        @Nullable Instant completedAt,
        @Nullable String lastError,
        @Nullable Integer progress,
        @Nullable String progressMessage
    ) {}

    /** Topic metadata and cluster-wide pause status. */
    record TopicInfo(
        String name,
        Ordering ordering,
        boolean blockLaneOnDeadLetter,
        Retention retention,
        @Nullable Instant pausedAt,
        boolean processingLocally
    ) {
        public boolean paused() {
            return pausedAt != null;
        }
    }

    /** Worker node lease and liveness snapshot from {@code varde.node}. */
    record NodeInfo(
        long id,
        String name,
        Instant startedAt,
        Instant heartbeatAt,
        Instant expiresAt,
        @Nullable Instant stoppedAt,
        boolean alive
    ) {}

    /** Live active task row with progress and cancel-request telemetry. */
    record ActiveTaskInfo(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        @Nullable String nodeName,
        Instant createdAt,
        @Nullable Integer progress,
        @Nullable String progressMessage,
        @Nullable Instant progressAt,
        @Nullable Instant cancelRequestedAt
    ) {}

    /** State of a task that is still in {@code varde.run_queue}. */
    enum QueueState {
        READY,
        ACTIVE,
        /** Delayed, retrying after a failure, or postponed with {@link Decision#later}. */
        SCHEDULED,
        /** A {@link BatchDraft} callback waiting for its batch to finish. Never claimed, promoted or expired. */
        HELD;

        public short code() {
            return switch (this) {
                case READY -> 0;
                case ACTIVE -> 1;
                case SCHEDULED -> 2;
                case HELD -> 3;
            };
        }

        public static QueueState fromCode(short code) {
            return switch (code) {
                case 0 -> READY;
                case 1 -> ACTIVE;
                case 2 -> SCHEDULED;
                case 3 -> HELD;
                default -> throw new IllegalArgumentException("Unknown queue state code: " + code);
            };
        }
    }

    /** A ready, scheduled or active task in {@code varde.run_queue}. */
    record QueuedTask(
        long taskId,
        String topic,
        String identifier,
        QueueState state,
        int priority,
        int claims,
        int failures,
        Instant createdAt,
        Instant runAt,
        @Nullable Instant expiresAt,
        @Nullable String nodeName,
        @Nullable Integer progress,
        @Nullable Instant cancelRequestedAt
    ) {}

    @SuppressWarnings("ArrayRecordComponent")
    record DeadLetterTask(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        Instant createdAt,
        Instant deadAt,
        String contentType,
        byte @Nullable [] payload,
        Map<String, String> headers,
        @Nullable String lastError
    ) {}

    record CompletedTask(
        long taskId,
        String topic,
        String identifier,
        Outcome outcome,
        int claims,
        int failures,
        Instant createdAt,
        Instant completedAt,
        @Nullable String lastError
    ) {}

    /** Keyset position in {@link #outcomes}: the row to continue after, in newest-first order. */
    record OutcomeCursor(Instant completedAt, long taskId) {

        public OutcomeCursor {
            Objects.requireNonNull(completedAt, "completedAt");
        }

        public static OutcomeCursor of(CompletedTask last) {
            return new OutcomeCursor(last.completedAt(), last.taskId());
        }
    }

    /** Outcome counts for one topic over {@code [from, to)}; {@link #counts()} holds every {@link Outcome}. */
    record OutcomeCounts(String topic, Instant from, Instant to, Map<Outcome, Long> counts) {

        public OutcomeCounts {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
            EnumMap<Outcome, Long> all = new EnumMap<>(Outcome.class);
            for (Outcome o : Outcome.values()) {
                all.put(o, counts.getOrDefault(o, 0L));
            }
            counts = Collections.unmodifiableMap(all);
        }

        public long count(Outcome outcome) {
            return counts.getOrDefault(outcome, 0L);
        }

        public long total() {
            long sum = 0;
            for (long c : counts.values()) {
                sum += c;
            }
            return sum;
        }
    }

    /**
     * A fan-in batch. {@code pending} children have not finished yet; the other counts add up to
     * {@code total - pending}. {@code result} and {@code finishedAt} are set once the last child
     * finished. {@code callbackTaskId} is the callback that was released, or null if none.
     */
    record BatchInfo(
        long batchId,
        Instant createdAt,
        @Nullable Instant finishedAt,
        BatchDraft.@Nullable Result result,
        @Nullable Long callbackTaskId,
        int total,
        int pending,
        int succeeded,
        int filtered,
        int cancelled,
        int expired,
        int discarded,
        int deadLettered
    ) {
        public boolean isFinished() {
            return finishedAt != null;
        }
    }

    enum Outcome {
        SUCCEEDED,
        CANCELLED,
        EXPIRED,
        DISCARDED,
        /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
        FILTERED;

        public short code() {
            return switch (this) {
                case SUCCEEDED -> 1;
                case CANCELLED -> 2;
                case EXPIRED -> 3;
                case DISCARDED -> 4;
                case FILTERED -> 5;
            };
        }

        public static Outcome fromCode(short code) {
            return switch (code) {
                case 1 -> SUCCEEDED;
                case 2 -> CANCELLED;
                case 3 -> EXPIRED;
                case 4 -> DISCARDED;
                case 5 -> FILTERED;
                default -> throw new IllegalArgumentException("Unknown outcome code: " + code);
            };
        }
    }
}
