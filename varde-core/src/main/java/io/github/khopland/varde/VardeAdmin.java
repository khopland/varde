package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * Administrative and inspection operations with typed {@link TopicSpec} and {@link String} overloads.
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
     * This API with a limit on how long each of its statements may run, rounded up to whole seconds; one
     * that takes longer fails with a {@link VardeException}. For callers that shouldn't wait on a slow
     * query, or keep the database busy with it, such as a dashboard. Without this there is no limit but
     * the database's.
     */
    default VardeAdmin withQueryTimeout(Duration timeout) {
        throw new UnsupportedOperationException("This VardeAdmin has no query timeouts");
    }

    default TopicStats stats(Class<? extends TopicSpec<?>> topic) {
        return stats(SpecResolver.topicName(topic));
    }

    TopicStats stats(String topic);

    default List<DeadLetterTask> deadLetters(Class<? extends TopicSpec<?>> topic, int limit) {
        return deadLetters(SpecResolver.topicName(topic), limit);
    }

    List<DeadLetterTask> deadLetters(String topic, int limit);

    /**
     * Lists one page of a topic's dead letters in ascending task-id order. Pass {@code 0} as {@code afterTaskId}
     * for the first page, then the last returned {@link DeadLetterTask#taskId()} for the next.
     */
    default List<DeadLetterTask> deadLetters(Class<? extends TopicSpec<?>> topic, long afterTaskId, int limit) {
        return deadLetters(SpecResolver.topicName(topic), afterTaskId, limit);
    }

    List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit);

    /**
     * Moves dead letters back to the ready queue with fresh retry attempts and wakes the topic's
     * workers on every node. Returns the number revived.
     */
    int reviveDeadLetters(long... taskIds);

    /**
     * Moves dead letters belonging to {@code topic} back to the ready queue; task ids belonging to
     * other topics are ignored.
     */
    default int reviveDeadLetters(String topic, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped reviveDeadLetters is not supported by this VardeAdmin implementation");
    }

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
    <T> Optional<Long> reviveWithPayload(Class<? extends TopicSpec<T>> topic, long taskId, @Nullable T newPayload);

    /**
     * Discards dead letters into {@code varde.task_outcome} with outcome {@link Outcome#DISCARDED}, keeping
     * the last error and payload copy. A discarded task can be {@linkplain #replay replayed} while its
     * outcome row is still retained.
     */
    int discardDeadLetters(long... taskIds);

    /**
     * Discards dead letters with optional operator audit metadata ({@code reason} and {@code discardedBy}),
     * recorded on the resulting {@link CompletedTask} and {@link TaskSummary} while preserving {@code lastError}.
     */
    default int discardDeadLetters(@Nullable String reason, @Nullable String discardedBy, long... taskIds) {
        return discardDeadLetters(taskIds);
    }

    /**
     * Discards dead letters belonging to {@code topic}; task ids belonging to other topics are ignored.
     */
    default int discardDeadLetters(String topic, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped discardDeadLetters is not supported by this VardeAdmin implementation");
    }

    /**
     * Discards dead letters belonging to {@code topic} with optional operator audit metadata.
     */
    default int discardDeadLetters(
        String topic, @Nullable String reason, @Nullable String discardedBy, long... taskIds
    ) {
        return discardDeadLetters(topic, taskIds);
    }

    /**
     * Discards up to {@link Selector#limit()} dead letters matching {@code selector} (lowest task id first), exactly
     * like {@link #discardDeadLetters(long...)}. Loop until it returns {@code 0}. Accepts the same filters as
     * {@link #reviveDeadLetters(Selector)}.
     */
    int discardDeadLetters(Selector selector);

    /**
     * Discards up to {@link Selector#limit()} dead letters matching {@code selector} with optional operator
     * audit metadata.
     */
    default int discardDeadLetters(Selector selector, @Nullable String reason, @Nullable String discardedBy) {
        return discardDeadLetters(selector);
    }

    /** Promotes scheduled or retrying tasks immediately to ready state and wakes workers on every node. */
    int runNow(long... taskIds);

    /**
     * Promotes scheduled or retrying tasks belonging to {@code topic} immediately to ready state;
     * task ids belonging to other topics are ignored.
     */
    default int runNow(String topic, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped runNow is not supported by this VardeAdmin implementation");
    }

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
     * Cancels tasks belonging to {@code topic}; task ids belonging to other topics are ignored.
     */
    default int cancel(String topic, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped cancel is not supported by this VardeAdmin implementation");
    }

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
    default boolean pause(Class<? extends TopicSpec<?>> topic) {
        return pause(SpecResolver.topicName(topic));
    }

    boolean pause(String topic);

    /**
     * Pauses claiming for a topic cluster-wide with optional operator metadata; returns false if already
     * paused or unknown.
     */
    default boolean pause(Class<? extends TopicSpec<?>> topic, @Nullable String reason, @Nullable String pausedBy) {
        return pause(SpecResolver.topicName(topic), reason, pausedBy);
    }

    default boolean pause(String topic, @Nullable String reason, @Nullable String pausedBy) {
        return pause(topic);
    }

    /** Resumes claiming for a paused topic cluster-wide and wakes workers; returns false if not paused. */
    default boolean resume(Class<? extends TopicSpec<?>> topic) {
        return resume(SpecResolver.topicName(topic));
    }

    boolean resume(String topic);

    /**
     * Suspends ready or scheduled tasks so workers skip them until released via {@link #resumeSuspended}.
     */
    default int suspend(long... taskIds) {
        return suspend((String) null, taskIds);
    }

    default int suspend(@Nullable String reason, long... taskIds) {
        throw new UnsupportedOperationException("suspend is not supported by this VardeAdmin implementation");
    }

    /**
     * Suspends ready or scheduled tasks belonging to {@code topic}; task ids belonging to other
     * topics are ignored.
     */
    default int suspend(String topic, @Nullable String reason, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped suspend is not supported by this VardeAdmin implementation");
    }

    /** Suspends up to {@link Selector#limit()} ready or scheduled tasks matching {@code selector}. */
    default int suspend(Selector selector, @Nullable String reason) {
        throw new UnsupportedOperationException("suspend is not supported by this VardeAdmin implementation");
    }

    /** Moves suspended tasks back to ready state and wakes workers on every node. */
    default int resumeSuspended(long... taskIds) {
        throw new UnsupportedOperationException("resumeSuspended is not supported by this VardeAdmin implementation");
    }

    /**
     * Moves suspended tasks belonging to {@code topic} back to ready state; task ids belonging to
     * other topics are ignored.
     */
    default int resumeSuspended(String topic, long... taskIds) {
        throw new UnsupportedOperationException("Topic-scoped resumeSuspended is not supported by this VardeAdmin implementation");
    }

    /** Releases up to {@link Selector#limit()} suspended tasks matching {@code selector} back to ready. */
    default int resumeSuspended(Selector selector) {
        throw new UnsupportedOperationException("resumeSuspended is not supported by this VardeAdmin implementation");
    }

    /** Lists one page of a topic's suspended tasks in ascending task-id order. */
    default List<QueuedTask> suspendedTasks(Class<? extends TopicSpec<?>> topic, long afterTaskId, int limit) {
        return queuedTasks(topic, QueueState.SUSPENDED, afterTaskId, limit);
    }

    default List<QueuedTask> suspendedTasks(String topic, long afterTaskId, int limit) {
        return queuedTasks(topic, QueueState.SUSPENDED, afterTaskId, limit);
    }

    /**
     * Enqueues raw tasks directly by topic name without needing the Java payload class. Useful for
     * admin consoles and manual operational interventions.
     */
    default long pushRaw(String topic, ManualTask task) {
        List<Long> ids = pushRaw(topic, List.of(Objects.requireNonNull(task, "task")));
        return ids.getFirst();
    }

    default List<Long> pushRaw(String topic, List<ManualTask> tasks) {
        throw new UnsupportedOperationException("pushRaw is not supported by this VardeAdmin implementation");
    }

    /**
     * Permanently deletes a retired or renamed topic: its {@code varde.topic} row, its dead letters, and its
     * completed outcomes.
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
     * {@link #topics()}, {@link #queueSnapshots()} and {@code varde.task_view} atomically. Outcomes are then deleted
     * in bounded batches, one transaction per batch. If that cleanup is interrupted, the remaining rows stay in
     * {@code varde.task_outcome}, unreachable from the API. Topic ids are never reused.
     *
     * @return what was deleted, or empty if no topic has this name
     * @throws TopicInUseException if the topic is still in use
     */
    default Optional<DeletedTopic> deleteTopic(Class<? extends TopicSpec<?>> topic) {
        return deleteTopic(SpecResolver.topicName(topic));
    }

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
     * Accepts identifier, created, completed, {@link Selector#outcome() outcome} and error filters. Outcomes without
     * a retained payload cannot be replayed and are skipped.
     */
    ReplayResult replay(Selector selector);

    default List<CompletedTask> recentOutcomes(Class<? extends TopicSpec<?>> topic, int limit) {
        return recentOutcomes(SpecResolver.topicName(topic), limit);
    }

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
    default List<CompletedTask> outcomes(
        Class<? extends TopicSpec<?>> topic,
        Instant from,
        Instant to,
        @Nullable Outcome outcome,
        @Nullable OutcomeCursor before,
        int limit
    ) {
        return outcomes(SpecResolver.topicName(topic), from, to, outcome, before, limit);
    }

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
    default OutcomeCounts outcomeCounts(Class<? extends TopicSpec<?>> topic, Instant from, Instant to) {
        return outcomeCounts(SpecResolver.topicName(topic), from, to);
    }

    OutcomeCounts outcomeCounts(String topic, Instant from, Instant to);

    /**
     * Counts finished tasks by outcome for every topic with {@code from <= completedAt < to}, ordered by topic name.
     * Topics with no outcomes in the window are left out.
     */
    List<OutcomeCounts> outcomeCounts(Instant from, Instant to);

    /** Looks up a task by id across active/ready/scheduled queue, dead letters, and outcomes. */
    Optional<TaskSummary> find(long taskId);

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
    default List<ActiveTaskInfo> activeTasks(Class<? extends TopicSpec<?>> topic, int limit) {
        return activeTasks(SpecResolver.topicName(topic), limit);
    }

    List<ActiveTaskInfo> activeTasks(String topic, int limit);

    /**
     * Lists one page of a topic's queued tasks (ready, scheduled and active) in ascending task-id order.
     * Pass {@code 0} as {@code afterTaskId} for the first page, then the last returned
     * {@link QueuedTask#taskId()} for the next. A {@code null} state lists every state.
     */
    default List<QueuedTask> queuedTasks(
        Class<? extends TopicSpec<?>> topic,
        @Nullable QueueState state,
        long afterTaskId,
        int limit
    ) {
        return queuedTasks(SpecResolver.topicName(topic), state, afterTaskId, limit);
    }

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
    default RateLimitOverride setRateLimit(Class<? extends TopicSpec<?>> topic, int permits, Duration per, int burst) {
        return setRateLimit(SpecResolver.topicName(topic), permits, per, burst);
    }

    default RateLimitOverride setRateLimit(String topic, int permits, Duration per, int burst) {
        return setRateLimit(topic, permits, per, burst, null, null);
    }

    /**
     * Sets or updates a cluster-wide live rate-limit override with optional actor attribution and
     * optimistic-concurrency revision check.
     *
     * @param expectedRevision when non-null, requires the stored revision to match (or 0 to require insert-only);
     *                         throws {@link RateLimitConflictException} on mismatch
     */
    default RateLimitOverride setRateLimit(
        Class<? extends TopicSpec<?>> topic,
        int permits,
        Duration per,
        int burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) {
        return setRateLimit(SpecResolver.topicName(topic), permits, per, burst, updatedBy, expectedRevision);
    }

    default RateLimitOverride setRateLimit(
        String topic,
        int permits,
        Duration per,
        int burst,
        @Nullable String updatedBy,
        @Nullable Long expectedRevision
    ) {
        throw new UnsupportedOperationException("setRateLimit is not supported by this VardeAdmin implementation");
    }

    /** Clears the live rate-limit override for {@code topic}, reverting nodes to their code-configured default. */
    default boolean clearRateLimit(Class<? extends TopicSpec<?>> topic) {
        return clearRateLimit(SpecResolver.topicName(topic), null);
    }

    default boolean clearRateLimit(String topic) {
        return clearRateLimit(topic, null);
    }

    default boolean clearRateLimit(Class<? extends TopicSpec<?>> topic, @Nullable Long expectedRevision) {
        return clearRateLimit(SpecResolver.topicName(topic), expectedRevision);
    }

    default boolean clearRateLimit(String topic, @Nullable Long expectedRevision) {
        return false;
    }

    /** Lists all persisted cluster-wide rate-limit overrides, ordered by topic name. */
    default List<RateLimitOverride> rateLimits() {
        return List.of();
    }

    /** Returns the persisted live rate-limit override for {@code topic}, or empty if none is set. */
    default Optional<RateLimitOverride> rateLimit(Class<? extends TopicSpec<?>> topic) {
        return rateLimit(SpecResolver.topicName(topic));
    }

    /** Returns the persisted live rate-limit override for {@code topic}, or empty if none is set. */
    default Optional<RateLimitOverride> rateLimit(String topic) {
        Objects.requireNonNull(topic, "topic");
        for (RateLimitOverride override : rateLimits()) {
            if (override.topic().equals(topic)) {
                return Optional.of(override);
            }
        }
        return Optional.empty();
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
     * Keyset-paged query over tasks matching {@code selector} in {@code scope}, ordered by ascending
     * ({@code descending == false}) or descending ({@code descending == true}) task id.
     */
    default List<TaskSummary> query(SelectorScope scope, Selector selector, boolean descending) {
        if (!descending) {
            return preview(scope, selector);
        }
        throw new UnsupportedOperationException("descending query is not supported by this VardeAdmin implementation");
    }

    /**
     * Resolves a timestamp to the nearest task id across queued, dead-lettered, and finished tasks.
     *
     * @param preceding when {@code true}, returns the highest task id created at or before {@code timestamp};
     *                  when {@code false}, returns the lowest task id created at or after {@code timestamp}
     */
    default Optional<Long> resolveTaskId(Instant timestamp, boolean preceding) {
        throw new UnsupportedOperationException("resolveTaskId is not supported by this VardeAdmin implementation");
    }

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
        /** Replayable finished tasks in {@code varde.task_outcome}. */
        OUTCOME
    }

    /** One persisted live rate-limit override from {@code varde.topic_rate_limit}. */
    record RateLimitOverride(
        String topic,
        int permits,
        Duration per,
        int burst,
        Instant updatedAt,
        @Nullable String updatedBy,
        long revision
    ) {
        public RateLimitOverride(String topic, int permits, Duration per, int burst, Instant updatedAt) {
            this(topic, permits, per, burst, updatedAt, null, 1L);
        }
    }

    /** Thrown when a rate-limit update or delete fails an optimistic-concurrency revision check. */
    final class RateLimitConflictException extends VardeException {

        private static final long serialVersionUID = 1L;

        public RateLimitConflictException(String message) {
            super(message);
        }
    }

    /** Specification for manually pushing a raw task via {@link #pushRaw}. */
    @SuppressWarnings("ArrayRecordComponent")
    record ManualTask(
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        Map<String, String> headers,
        Insertion insertion,
        @Nullable Instant runAt,
        boolean suspended,
        @Nullable String suspendReason
    ) {
        public ManualTask(
            String identifier,
            String contentType,
            byte @Nullable [] payload,
            Map<String, String> headers,
            Insertion insertion,
            @Nullable Instant runAt,
            boolean suspended,
            @Nullable String suspendReason
        ) {
            Objects.requireNonNull(identifier, "identifier");
            if (identifier.isBlank()) {
                throw new IllegalArgumentException("identifier must not be blank");
            }
            this.identifier = identifier;
            this.contentType = contentType == null || contentType.isBlank() ? "bin" : contentType;
            this.payload = payload;
            this.headers = copyHeaders(headers);
            this.insertion = insertion == null ? Insertion.APPEND : insertion;
            this.runAt = runAt;
            this.suspended = suspended;
            this.suspendReason = suspendReason;
        }
    }

    record TopicStats(long ready, long active, long scheduled, long deadLetter, long suspended) {
        public TopicStats(long ready, long active, long scheduled, long deadLetter) {
            this(ready, active, scheduled, deadLetter, 0L);
        }
    }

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
        long beforeTaskId,
        Map<String, String> headers,
        int limit
    ) {
        /** Upper bound on {@link #limit()}, so every bulk statement stays short. */
        public static final int MAX_LIMIT = 10_000;

        public Selector(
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
            this(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, outcome, afterTaskId, 0L, Map.of(), limit);
        }

        public Selector {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic must not be blank");
            }
            if (limit < 1 || limit > MAX_LIMIT) {
                throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT + ": " + limit);
            }
            if (errorContains != null && errorContains.isEmpty()) {
                throw new IllegalArgumentException("errorContains must not be empty");
            }
            if (afterTaskId < 0) {
                throw new IllegalArgumentException("afterTaskId must be >= 0: " + afterTaskId);
            }
            if (beforeTaskId < 0) {
                throw new IllegalArgumentException("beforeTaskId must be >= 0: " + beforeTaskId);
            }
            headers = copyHeaders(headers);
        }

        public static Builder builder(String topic) {
            Objects.requireNonNull(topic, "topic");
            if (topic.isBlank()) {
                throw new IllegalArgumentException("topic must not be blank");
            }
            return new Builder(topic);
        }

        public static Builder builder(Class<? extends TopicSpec<?>> topic) {
            return builder(SpecResolver.topicName(topic));
        }

        /** This selector with a new {@link #afterTaskId()} cursor. */
        public Selector withAfterTaskId(long taskId) {
            return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, outcome, taskId, beforeTaskId, headers, limit);
        }

        /** This selector with a new {@link #beforeTaskId()} cursor. */
        public Selector withBeforeTaskId(long taskId) {
            return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, outcome, afterTaskId, taskId, headers, limit);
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
            private long beforeTaskId;
            private final Map<String, String> headers = new LinkedHashMap<>();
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

            /** Only tasks with a strictly smaller task id ({@code task_id < beforeTaskId}). {@code 0} means unbounded. */
            public Builder beforeTaskId(long beforeTaskId) {
                this.beforeTaskId = beforeTaskId;
                return this;
            }

            /** Matches tasks whose JSON headers contain {@code key = value}. */
            public Builder header(String key, String value) {
                Objects.requireNonNull(key, "key");
                Objects.requireNonNull(value, "value");
                this.headers.put(key, value);
                return this;
            }

            /** Matches tasks whose JSON headers contain every entry in {@code headers}. */
            public Builder headers(Map<String, String> headers) {
                Objects.requireNonNull(headers, "headers");
                for (Map.Entry<String, String> entry : headers.entrySet()) {
                    if (entry.getKey() == null || entry.getValue() == null) {
                        throw new IllegalArgumentException("header keys and values must not be null");
                    }
                }
                this.headers.putAll(headers);
                return this;
            }

            /** Maximum rows one call touches, {@code 1..}{@value Selector#MAX_LIMIT}. */
            public Builder limit(int limit) {
                this.limit = limit;
                return this;
            }

            public Selector build() {
                return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                    completedAfter, completedBefore, errorContains, outcome, afterTaskId, beforeTaskId, headers, limit);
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
        Instant takenAt,
        long suspended
    ) {
        public TopicQueueSnapshot(
            String topic,
            long ready,
            long active,
            long scheduled,
            long deadLetter,
            long failing,
            @Nullable Instant oldestReadyAt,
            @Nullable Instant oldestFailingAt,
            Instant takenAt
        ) {
            this(topic, ready, active, scheduled, deadLetter, failing, oldestReadyAt, oldestFailingAt, takenAt, 0L);
        }
    }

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
        Map<String, String> headers,
        @Nullable String discardReason,
        @Nullable String discardedBy
    ) {
        public TaskSummary(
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
            Map<String, String> headers
        ) {
            this(taskId, topic, identifier, state, claims, failures, parentId, rootId, createdAt, completedAt,
                lastError, headers, null, null);
        }

        public TaskSummary(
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
            @Nullable String lastError
        ) {
            this(taskId, topic, identifier, state, claims, failures, parentId, rootId, createdAt, completedAt,
                lastError, Map.of(), null, null);
        }

        public TaskSummary {
            headers = headers == null || headers.isEmpty()
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        }

        /** Alias for {@link #lastError()} when carrying {@link Decision#success(String)} detail or filter/suspend reason. */
        public @Nullable String detail() {
            return lastError;
        }
    }

    /** Topic metadata and cluster-wide pause status. */
    record TopicInfo(
        String name,
        Ordering ordering,
        Retention retention,
        @Nullable Instant pausedAt,
        boolean processingLocally,
        @Nullable String pausedReason,
        @Nullable String pausedBy,
        @Nullable DeadLetterAutoRevive deadLetterAutoRevive,
        LaneBlocking laneBlocking
    ) {
        public TopicInfo(
            String name,
            Ordering ordering,
            Retention retention,
            @Nullable Instant pausedAt,
            boolean processingLocally,
            @Nullable String pausedReason,
            @Nullable String pausedBy,
            @Nullable DeadLetterAutoRevive deadLetterAutoRevive
        ) {
            this(name, ordering, retention, pausedAt, processingLocally, pausedReason, pausedBy,
                deadLetterAutoRevive, LaneBlocking.NONE);
        }

        public TopicInfo(
            String name,
            Ordering ordering,
            Retention retention,
            @Nullable Instant pausedAt,
            boolean processingLocally,
            @Nullable String pausedReason,
            @Nullable String pausedBy
        ) {
            this(name, ordering, retention, pausedAt, processingLocally, pausedReason, pausedBy,
                null, LaneBlocking.NONE);
        }

        public TopicInfo(
            String name,
            Ordering ordering,
            Retention retention,
            @Nullable Instant pausedAt,
            boolean processingLocally
        ) {
            this(name, ordering, retention, pausedAt, processingLocally, null, null, null);
        }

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

    /** Live active task row with cancel-request telemetry. */
    record ActiveTaskInfo(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        @Nullable String nodeName,
        Instant createdAt,
        @Nullable Instant cancelRequestedAt
    ) {}

    /** State of a task that is still in {@code varde.run_queue}. */
    enum QueueState {
        READY,
        ACTIVE,
        /** Delayed, retrying after a failure, or postponed with {@link Decision#later}. */
        SCHEDULED,
        /** Parked via {@link Decision#suspend}, {@link TaskDraft.Builder#suspended}, or {@link VardeAdmin#suspend}. */
        SUSPENDED;

        public short code() {
            return switch (this) {
                case READY -> 0;
                case ACTIVE -> 1;
                case SCHEDULED -> 2;
                case SUSPENDED -> 3;
            };
        }

        public static QueueState fromCode(short code) {
            return switch (code) {
                case 0 -> READY;
                case 1 -> ACTIVE;
                case 2 -> SCHEDULED;
                case 3 -> SUSPENDED;
                default -> throw new IllegalArgumentException("Unknown queue state code: " + code);
            };
        }
    }

    /** A ready, scheduled, suspended, or active task in {@code varde.run_queue}. */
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
        @Nullable Instant cancelRequestedAt,
        @Nullable String suspendReason
    ) {
        public QueuedTask(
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
            @Nullable Instant cancelRequestedAt
        ) {
            this(taskId, topic, identifier, state, priority, claims, failures, createdAt, runAt, expiresAt,
                nodeName, cancelRequestedAt, null);
        }
    }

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
        @Nullable String lastError,
        @Nullable String discardReason,
        @Nullable String discardedBy
    ) {
        public CompletedTask(
            long taskId,
            String topic,
            String identifier,
            Outcome outcome,
            int claims,
            int failures,
            Instant createdAt,
            Instant completedAt,
            @Nullable String lastError
        ) {
            this(taskId, topic, identifier, outcome, claims, failures, createdAt, completedAt, lastError, null, null);
        }

        /** Alias for {@link #lastError()} when carrying {@link Decision#success(String)} detail or filter reason. */
        public @Nullable String detail() {
            return lastError;
        }
    }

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

    private static Map<String, String> copyHeaders(@Nullable Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return Map.of();
        }
        Map<String, String> copy = new LinkedHashMap<>(headers.size());
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                throw new IllegalArgumentException("header keys and values must not be null");
            }
            copy.put(entry.getKey(), entry.getValue());
        }
        return Collections.unmodifiableMap(copy);
    }
}
