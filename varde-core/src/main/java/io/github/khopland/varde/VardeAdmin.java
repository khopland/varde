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
 * Looks at and changes what is in the queue, on every node and for tasks of any kind: {@link Varde#admin()}.
 *
 * <p>{@link #topic(TopicRef)} has what concerns one topic, {@link #tasks} what can be done to tasks, by their ids or by a
 * bounded {@link Selector}, {@link #batches()} what concerns batches, {@link #cluster()} what can be read about all topics
 * and nodes, and this interface the rest:
 *
 * <pre>{@code
 * admin.topic(ORDERS).pause("the ERP is down", "kari");
 * admin.tasks(4711).cancel();
 *
 * TaskAdmin refused = admin.tasks(Selector.builder(ORDERS).errorContains("Connection refused").limit(1_000).build());
 * while (refused.revive() > 0) { }
 * }</pre>
 *
 * <p>Every change commits on its own, whatever transaction the caller has open.
 */
public interface VardeAdmin {

    /**
     * This API with a limit on how long each of its statements may run, rounded up to whole seconds; one
     * that takes longer fails with a {@link VardeException}. For callers that shouldn't wait on a slow
     * query, or keep the database busy with it, such as a dashboard. Without this there is no limit but
     * the database's.
     */
    VardeAdmin withQueryTimeout(Duration timeout);

    /**
     * This API for someone, whose name goes into {@link #history()} with everything they change, and to where a pause or a
     * discard says who did it, unless that call has another name:
     *
     * <pre>{@code
     * admin.by("kari").tasks(4711).cancel();
     * }</pre>
     */
    VardeAdmin by(String name);

    /** Who did what by hand, and when. */
    AdminHistory history();

    /** One topic: its tasks, its history, and whether it is paused. */
    default TopicAdmin topic(TopicRef<?> topic) {
        return topic(Objects.requireNonNull(topic, "topic").name());
    }

    /** One topic by name, also one that this node knows nothing about. */
    TopicAdmin topic(String topic);

    /** The tasks with these ids, whatever their topic. See {@link TopicAdmin#tasks(long...)} for those of one topic. */
    TaskAdmin tasks(long... taskIds);

    /** The tasks that {@code selector} picks at the time of each call. */
    TaskAdmin tasks(Selector selector);

    /** The batches of {@link Varde#batches()}. */
    BatchAdmin batches();

    /** Every topic and node, and the state of the queue as a whole. */
    ClusterAdmin cluster();

    // ---- one task ----

    /** The task with this id, queued or finished. */
    Optional<TaskSummary> find(long taskId);

    /**
     * What is wrong with the queue now, and what to do about it: topics that stand still and why, transactions that keep
     * Postgres from cleaning up, connections that are short, settings that differ, and so on. What concerns nodes is about
     * this one. It answers within some ten seconds when the database doesn't, and says so if it could not check something.
     */
    Diagnosis diagnose();

    /**
     * Why a task does not run, or what it does instead: that its topic is paused, that another task of its key runs, that a
     * rate limit holds it back, and so on. What concerns nodes is about this one. Empty if the task is unknown or no longer
     * kept.
     */
    Optional<TaskExplanation> explain(long taskId);

    /**
     * The failed attempts recorded for a task, newest first: the latest 20 per task. Kept while the task
     * is queued or dead-lettered, and for the topic's retention after it finishes. A revived dead letter
     * gets a new task id; its earlier history stays under the old id.
     */
    List<AttemptError> attemptErrors(long taskId);

    /** {@link #lineage(long, int)} with up to 1,000 tasks. */
    default List<TaskSummary> lineage(long taskId) {
        return lineage(taskId, 1_000);
    }

    /**
     * The task that led to this one in the end and everything that came of it, by ascending task id. Empty if the task is
     * unknown or no longer kept.
     */
    List<TaskSummary> lineage(long taskId, int limit);

    /**
     * Revives a dead letter with another payload, which has to be one that the topic's {@link PayloadCodec} can read.
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter of {@code topic}
     */
    <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload);

    /**
     * Revives a dead letter with another payload, given as it is stored: bytes in the format {@code contentType} names,
     * such as JSON text for {@code "json"}. This is what {@code /varde/admin} and the dashboard use, which do not know the
     * payload's Java type. If this node runs the topic's handler, the payload has to be one that its {@link PayloadCodec}
     * can read, or this throws {@link IllegalArgumentException}; otherwise it is not checked. {@link #history()} records it
     * as a revive "with a new payload".
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter
     */
    Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload);

    /**
     * Tries to decode the payloads of the dead letters that {@code selector} picks, with the codec that this node's handler
     * for the topic uses, and changes nothing. Before a bulk revive it tells which of them would only fail again because
     * their handler cannot read them. Pages like the other calls: up to {@link Selector#limit()} dead letters, from
     * {@link Selector#afterTaskId()} on.
     *
     * @throws IllegalStateException if this node does not run the topic's handler, and so does not know how to read it
     */
    List<DecodeCheck> checkDecode(Selector selector);

    /**
     * Whether a dead letter's payload decodes ({@link #checkDecode(Selector)}).
     *
     * @param error why it does not, or null if it does
     */
    record DecodeCheck(long taskId, String contentType, @Nullable String error) {

        public boolean decodes() {
            return error == null;
        }
    }

    /** Dead letters of a topic grouped by normalized error signature ({@link TopicAdmin#deadLetterGroups(int)}). */
    record DeadLetterGroup(
        String signature,
        long count,
        Instant oldestDeadAt,
        Instant newestDeadAt,
        long sampleTaskId,
        String sampleIdentifier,
        @Nullable String sampleError
    ) {}

    /**
     * Pacing options for {@link TaskAdmin#revive(ReviveOptions)}.
     *
     * @param ratePerSecond tasks revived per second, or {@code null} to revive immediately
     * @param burst         tasks released per tick when {@code ratePerSecond} is set ({@code >= 1})
     * @param startAt       earliest {@code run_at} for the first revived task, or {@code null} for now; pass
     *                      {@link ReviveResult#nextRunAt()} from the previous page to chain multi-page revives
     */
    record ReviveOptions(@Nullable Double ratePerSecond, int burst, @Nullable Instant startAt) {

        public ReviveOptions {
            if (ratePerSecond != null && (!Double.isFinite(ratePerSecond) || ratePerSecond <= 0.0)) {
                throw new IllegalArgumentException("ratePerSecond must be finite and > 0: " + ratePerSecond);
            }
            if (burst < 1) {
                throw new IllegalArgumentException("burst must be >= 1: " + burst);
            }
        }

        /** Revives all matching dead letters immediately. */
        public static ReviveOptions immediate() {
            return new ReviveOptions(null, 1, null);
        }

        /** Revives matching dead letters staggered at {@code tasksPerSecond} (1 task per tick). */
        public static ReviveOptions atRate(double tasksPerSecond) {
            return new ReviveOptions(tasksPerSecond, 1, null);
        }

        /** Revives matching dead letters staggered at {@code tasksPerSecond} in bursts of {@code burst}. */
        public static ReviveOptions atRate(double tasksPerSecond, int burst) {
            return new ReviveOptions(tasksPerSecond, burst, null);
        }

        /** Returns a copy starting at {@code startAt} (typically {@link ReviveResult#nextRunAt()} of the previous page). */
        public ReviveOptions withStartAt(@Nullable Instant startAt) {
            return new ReviveOptions(ratePerSecond, burst, startAt);
        }
    }

    /**
     * Result of {@link TaskAdmin#revive(ReviveOptions)}.
     *
     * @param revived   how many dead letters were revived
     * @param nextRunAt suggested {@link ReviveOptions#startAt()} for the next page so chunks form one continuous ramp
     */
    record ReviveResult(int revived, Instant nextRunAt) {
        public ReviveResult {
            Objects.requireNonNull(nextRunAt, "nextRunAt");
        }
    }

    /**
     * Pushes a finished task again: a new task with the same topic, identifier, payload and headers, whose parent is the
     * original.
     *
     * @return the new task id, or empty if the task is not kept, or without its payload
     */
    Optional<Long> replay(long taskId);

    /**
     * As {@link #replay(long)}, only if the task finished at exactly {@code completedAt}, which guards against
     * replaying a different run of the task than the one an operator looked at.
     */
    Optional<Long> replay(long taskId, Instant completedAt);

    // ---- many tasks ----

    /**
     * Replays up to {@link Selector#limit()} finished tasks, the lowest ids above {@link Selector#afterTaskId()} first. They
     * stay where they are, so page with {@link ReplayResult#lastTaskId()}, and bound the selection with
     * {@link Selector.Builder#completedBetween(Instant, Instant) completedBetween(from, to)} so that later pages don't pick up
     * the replayed tasks when they have finished:
     *
     * <pre>{@code
     * Selector sel = Selector.builder(topic).completedBetween(from, to).limit(1_000).build();
     * for (ReplayResult r = admin.replay(sel); r.replayed() > 0; r = admin.replay(sel.withAfterTaskId(r.lastTaskId()))) { }
     * }</pre>
     *
     * Accepts identifier, headers, created, completed, outcome and error filters. Skips tasks whose payload is not kept.
     */
    ReplayResult replay(Selector selector);

    /** How many tasks {@code selector} matches in {@code scope}, whatever its {@link Selector#limit()}. */
    long count(SelectorScope scope, Selector selector);

    /** Up to {@link Selector#limit()} tasks that {@code selector} matches in {@code scope}, by ascending task id. */
    default List<TaskSummary> preview(SelectorScope scope, Selector selector) {
        return query(scope, selector, false);
    }

    /**
     * One page of the tasks that {@code selector} matches in {@code scope}, by task id. Page with
     * {@link Selector#withAfterTaskId(long)}, or with {@link Selector#withBeforeTaskId(long)} when {@code descending}.
     */
    List<TaskSummary> query(SelectorScope scope, Selector selector, boolean descending);

    /** Tasks of every topic with exactly this identifier, newest id first. */
    List<TaskSummary> searchByIdentifier(String identifier, int limit);

    /**
     * The id of the task that was created closest to a time.
     *
     * @param preceding when {@code true}, the highest task id created at or before {@code timestamp};
     *                  when {@code false}, the lowest task id created at or after {@code timestamp}
     */
    Optional<Long> resolveTaskId(Instant timestamp, boolean preceding);

    // ---- what the methods above take and return ----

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
     * node row has since been pruned. Only the latest attempt has a {@code trace}, if it was not the first or the
     * task became a dead letter: the stack trace of the exception and its causes, shortened to where each was thrown and the
     * application's own lines.
     */
    record AttemptError(
        int attempt, Instant failedAt, @Nullable String node, AttemptKind kind, @Nullable String error, @Nullable String trace
    ) {}

    /**
     * One {@code run_queue} index. {@code estimatedBloat} is the estimated dead-space fraction (0..1);
     * {@code valid} is false while a concurrent build or rebuild is incomplete or after one failed.
     */
    record IndexStats(String name, long sizeBytes, double estimatedBloat, boolean valid) {}

    /** Which tasks a {@link Selector} targets during dry-run {@link #count} and {@link #preview} calls. */
    enum SelectorScope {
        /** Ready, active, and scheduled tasks in {@code varde.run_queue}. */
        QUEUE,
        /** Dead letters in {@code varde.task_outcome}. */
        DEAD_LETTER,
        /** Replayable finished tasks in {@code varde.task_outcome}, which leaves out dead letters. */
        OUTCOME
    }

    /**
     * The concurrency that {@link TopicAdmin#setConcurrency} has set for a topic.
     *
     * @param perNode the most tasks, or batches of a batch handler, that each node runs at once
     */
    record ConcurrencyOverride(
        String topic,
        int perNode,
        Instant updatedAt,
        @Nullable String updatedBy
    ) {
        /** The highest {@link #perNode()}, so that a slip of the finger does not take every node down. */
        public static final int MAX_PER_NODE = 10_000;
    }

    /** A task for {@link TopicAdmin#pushRaw}: what it carries is up to the caller. */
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
        /** Written out because a compact constructor loses that the payload may be null. */
        public ManualTask(
            String identifier, String contentType, byte @Nullable [] payload, Map<String, String> headers, Insertion insertion,
            @Nullable Instant runAt, boolean suspended, @Nullable String suspendReason
        ) {
            this.identifier = Checks.notBlank(identifier, "identifier");
            this.contentType = contentType == null || contentType.isBlank() ? "bin" : contentType;
            this.payload = payload;
            this.headers = copyHeaders(headers);
            this.insertion = insertion == null ? Insertion.APPEND : insertion;
            this.runAt = runAt;
            this.suspended = suspended;
            this.suspendReason = suspendReason;
        }
    }

    record TopicStats(long ready, long active, long scheduled, long deadLetter, long suspended) {}

    /** Result of {@link TopicAdmin#delete()}: the deleted topic and how many rows went with it. */
    record DeletedTopic(String topic, long deadLetters, long outcomes) {}

    /** Thrown by {@link TopicAdmin#delete()} when the topic is still in use; nothing was changed. */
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
     * Some of one topic's tasks, for {@link VardeAdmin#tasks(Selector)}, {@link #replay(Selector)} and the queries.
     *
     * <p>Lower time bounds ({@code ...After}) are inclusive and upper bounds ({@code ...Before}) exclusive. Each
     * operation accepts only the filters that apply to the rows it touches and rejects the rest with
     * {@link IllegalArgumentException}, so a filter is never silently ignored:
     *
     * <table>
     *   <caption>Filters per operation</caption>
     *   <tr><th>Operation</th><th>Filters</th></tr>
     *   <tr><td>{@code cancel}, {@code runNow}, {@code reschedule}, {@code reprioritize}, {@code suspend}</td>
     *       <td>identifier, headers, created, state</td></tr>
     *   <tr><td>{@code resume}</td><td>identifier, headers, created, errorContains (the reason)</td></tr>
     *   <tr><td>{@code revive}, {@code discard}</td>
     *       <td>identifier, headers, created, dead, errorContains</td></tr>
     *   <tr><td>{@code replay}</td><td>identifier, headers, created, completed, outcome, errorContains, afterTaskId</td></tr>
     * </table>
     */
    final class Selector {
        /** Upper bound on {@link #limit()}, so every bulk statement stays short. */
        public static final int MAX_LIMIT = 10_000;

        private final String topic;
        private final @Nullable String identifier;
        private final @Nullable QueueState state;
        private final @Nullable Instant createdAfter;
        private final @Nullable Instant createdBefore;
        private final @Nullable Instant deadAfter;
        private final @Nullable Instant deadBefore;
        private final @Nullable Instant completedAfter;
        private final @Nullable Instant completedBefore;
        private final @Nullable String errorContains;
        private final @Nullable String errorSignature;
        private final @Nullable Outcome outcome;
        private final long afterTaskId;
        private final long beforeTaskId;
        private final Map<String, String> headers;
        private final int limit;

        Selector(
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
            @Nullable String errorSignature,
            @Nullable Outcome outcome,
            long afterTaskId,
            long beforeTaskId,
            Map<String, String> headers,
            int limit
        ) {
            Checks.notBlank(topic, "topic");
            if (limit < 1 || limit > MAX_LIMIT) {
                throw new IllegalArgumentException("limit must be between 1 and " + MAX_LIMIT + ": " + limit);
            }
            if (errorContains != null && errorContains.isEmpty()) {
                throw new IllegalArgumentException("errorContains must not be empty");
            }
            if (errorSignature != null && errorSignature.isEmpty()) {
                throw new IllegalArgumentException("errorSignature must not be empty");
            }
            Checks.atLeast(0, afterTaskId, "afterTaskId");
            Checks.atLeast(0, beforeTaskId, "beforeTaskId");
            if (beforeTaskId != 0 && afterTaskId >= beforeTaskId) {
                throw new IllegalArgumentException(
                    "afterTaskId must be < beforeTaskId: " + afterTaskId + " >= " + beforeTaskId);
            }
            checkRange("created", createdAfter, createdBefore);
            checkRange("dead", deadAfter, deadBefore);
            checkRange("completed", completedAfter, completedBefore);
            this.topic = topic;
            this.identifier = identifier;
            this.state = state;
            this.createdAfter = createdAfter;
            this.createdBefore = createdBefore;
            this.deadAfter = deadAfter;
            this.deadBefore = deadBefore;
            this.completedAfter = completedAfter;
            this.completedBefore = completedBefore;
            this.errorContains = errorContains;
            this.errorSignature = errorSignature;
            this.outcome = outcome;
            this.afterTaskId = afterTaskId;
            this.beforeTaskId = beforeTaskId;
            this.headers = copyHeaders(headers);
            this.limit = limit;
        }

        /** Topic name (required). */
        public String topic() {
            return topic;
        }

        /** Exact task identifier, or {@code null} for any. */
        public @Nullable String identifier() {
            return identifier;
        }

        /** Queue state of {@code run_queue} rows, or {@code null} for any the operation touches. */
        public @Nullable QueueState state() {
            return state;
        }

        /** Inclusive lower bound on the task's creation time. */
        public @Nullable Instant createdAfter() {
            return createdAfter;
        }

        /** Exclusive upper bound on the task's creation time. */
        public @Nullable Instant createdBefore() {
            return createdBefore;
        }

        /** Inclusive lower bound on when the task was dead-lettered. */
        public @Nullable Instant deadAfter() {
            return deadAfter;
        }

        /** Exclusive upper bound on when the task was dead-lettered. */
        public @Nullable Instant deadBefore() {
            return deadBefore;
        }

        /** Inclusive lower bound on when the task finished. */
        public @Nullable Instant completedAfter() {
            return completedAfter;
        }

        /** Exclusive upper bound on when the task finished. */
        public @Nullable Instant completedBefore() {
            return completedBefore;
        }

        /** Case-sensitive substring of the last error. */
        public @Nullable String errorContains() {
            return errorContains;
        }

        /** Exact match on the normalized dead-letter error signature. */
        public @Nullable String errorSignature() {
            return errorSignature;
        }

        /** Finished-task outcome. */
        public @Nullable Outcome outcome() {
            return outcome;
        }

        /** Only tasks with a larger task id (keyset cursor for {@link #replay(Selector)}). */
        public long afterTaskId() {
            return afterTaskId;
        }

        /** Only tasks with a strictly smaller task id ({@code 0} means unbounded). */
        public long beforeTaskId() {
            return beforeTaskId;
        }

        /** JSON headers that matching tasks must contain. */
        public Map<String, String> headers() {
            return headers;
        }

        /** Maximum rows one call touches, {@code 1..}{@value #MAX_LIMIT}. */
        public int limit() {
            return limit;
        }

        private static void checkRange(String name, @Nullable Instant after, @Nullable Instant before) {
            if (after != null && before != null && after.isAfter(before)) {
                throw new IllegalArgumentException(
                    name + "After must not be after " + name + "Before: " + after + " > " + before);
            }
        }

        public static Builder builder(String topic) {
            return new Builder(Checks.notBlank(topic, "topic"));
        }

        public static Builder builder(TopicRef<?> topic) {
            return builder(Objects.requireNonNull(topic, "topic").name());
        }

        /** Returns a builder pre-filled with this selector's values. */
        public Builder toBuilder() {
            return new Builder(topic)
                .identifier(identifier)
                .state(state)
                .createdAfter(createdAfter)
                .createdBefore(createdBefore)
                .deadAfter(deadAfter)
                .deadBefore(deadBefore)
                .completedAfter(completedAfter)
                .completedBefore(completedBefore)
                .errorContains(errorContains)
                .errorSignature(errorSignature)
                .outcome(outcome)
                .afterTaskId(afterTaskId)
                .beforeTaskId(beforeTaskId)
                .headers(headers)
                .limit(limit);
        }

        /** This selector with a new {@link #afterTaskId()} cursor. */
        public Selector withAfterTaskId(long taskId) {
            return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, errorSignature, outcome, taskId, beforeTaskId, headers, limit);
        }

        /** This selector with a new {@link #beforeTaskId()} cursor. */
        public Selector withBeforeTaskId(long taskId) {
            return new Selector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, errorSignature, outcome, afterTaskId, taskId, headers, limit);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof Selector other
                && afterTaskId == other.afterTaskId
                && beforeTaskId == other.beforeTaskId
                && limit == other.limit
                && topic.equals(other.topic)
                && Objects.equals(identifier, other.identifier)
                && state == other.state
                && Objects.equals(createdAfter, other.createdAfter)
                && Objects.equals(createdBefore, other.createdBefore)
                && Objects.equals(deadAfter, other.deadAfter)
                && Objects.equals(deadBefore, other.deadBefore)
                && Objects.equals(completedAfter, other.completedAfter)
                && Objects.equals(completedBefore, other.completedBefore)
                && Objects.equals(errorContains, other.errorContains)
                && Objects.equals(errorSignature, other.errorSignature)
                && outcome == other.outcome
                && headers.equals(other.headers);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, errorSignature, outcome,
                afterTaskId, beforeTaskId, headers, limit
            );
        }

        @Override
        public String toString() {
            return "Selector["
                + "topic=" + topic
                + ", identifier=" + identifier
                + ", state=" + state
                + ", createdAfter=" + createdAfter
                + ", createdBefore=" + createdBefore
                + ", deadAfter=" + deadAfter
                + ", deadBefore=" + deadBefore
                + ", completedAfter=" + completedAfter
                + ", completedBefore=" + completedBefore
                + ", errorContains=" + errorContains
                + ", errorSignature=" + errorSignature
                + ", outcome=" + outcome
                + ", afterTaskId=" + afterTaskId
                + ", beforeTaskId=" + beforeTaskId
                + ", headers=" + headers
                + ", limit=" + limit
                + ']';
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
            private @Nullable String errorSignature;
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

            /** Inclusive lower bound on when the task finished. */
            public Builder completedAfter(@Nullable Instant completedAfter) {
                this.completedAfter = completedAfter;
                return this;
            }

            /** Exclusive upper bound on when the task finished. */
            public Builder completedBefore(@Nullable Instant completedBefore) {
                this.completedBefore = completedBefore;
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

            /** Exact match on the normalized dead-letter error signature (see {@link TopicAdmin#deadLetterGroups(int)}). */
            public Builder errorSignature(@Nullable String errorSignature) {
                this.errorSignature = errorSignature;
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
                this.headers.put(key, value);
                return this;
            }

            /** Matches tasks whose JSON headers contain every entry in {@code headers}. */
            public Builder headers(Map<String, String> headers) {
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
                    completedAfter, completedBefore, errorContains, errorSignature, outcome, afterTaskId, beforeTaskId,
                    headers, limit);
            }
        }
    }

    /**
     * What one topic's queue looked like at one moment.
     *
     * @param failing         tasks in the queue that have failed at least once. Dead letters only count in {@code deadLetter}
     * @param oldestReadyAt   when the ready task that has waited the longest became due, or null if none is ready
     * @param oldestFailingAt when the {@code failing} task that has failed the longest did so for the first time, or null
     */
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
        Map<String, String> headers,
        @Nullable String discardReason,
        @Nullable String discardedBy
    ) {
        public TaskSummary {
            headers = copyHeaders(headers);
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
        LaneBlocking laneBlocking
    ) {
        public boolean paused() {
            return pausedAt != null;
        }
    }

    /**
     * A node that runs tasks, from {@code varde.node}: its lease, whether it is alive, and the topics it runs. Producer-only
     * nodes have no row, so they are not listed.
     *
     * @param topics the names of the topics it runs, in order: those it has handlers for, less what its
     *               {@code includeTopics} and {@code excludeTopics} leave out
     */
    record NodeInfo(
        long id,
        String name,
        Instant startedAt,
        Instant heartbeatAt,
        Instant expiresAt,
        @Nullable Instant stoppedAt,
        boolean alive,
        List<String> topics
    ) {
        public NodeInfo {
            topics = List.copyOf(topics);
        }
    }

    /**
     * A running task, with its cancel request and what it last said about its progress
     * ({@link Task#reportProgress(int, String)}): at once on the node that runs it, a heartbeat later on the others.
     */
    record ActiveTaskInfo(
        long taskId,
        String topic,
        String identifier,
        int claims,
        int failures,
        @Nullable String nodeName,
        Instant createdAt,
        @Nullable Instant cancelRequestedAt,
        @Nullable TaskProgress progress
    ) {}

    /** State of a task that is still in {@code varde.run_queue}. */
    enum QueueState {
        READY(0),
        ACTIVE(1),
        /** Delayed, retrying after a failure, or postponed with {@link Decision#later}. */
        SCHEDULED(2),
        /** Parked via {@link Decision#suspend}, {@link TaskDraft.Builder#suspended}, or {@link TaskAdmin#suspend}. */
        SUSPENDED(3);

        private final int code;

        QueueState(int code) {
            this.code = code;
        }

        public short code() {
            return (short) code;
        }

        public static QueueState fromCode(short code) {
            return Checks.ofCode(values(), QueueState::code, code);
        }
    }

    /**
     * A ready, scheduled, suspended, or active task in {@code varde.run_queue}. An active one has the progress it last
     * reported, as {@link ActiveTaskInfo} has it.
     */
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
        @Nullable String suspendReason,
        @Nullable TaskProgress progress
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
        @Nullable String lastError,
        @Nullable String discardReason,
        @Nullable String discardedBy
    ) {
        /** Alias for {@link #lastError()} when carrying {@link Decision#success(String)} detail or filter reason. */
        public @Nullable String detail() {
            return lastError;
        }
    }

    /** Keyset position in {@link TopicAdmin#outcomes}: the row to continue after, in newest-first order. */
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
            return counts.values().stream().mapToLong(Long::longValue).sum();
        }
    }

    enum Outcome {
        SUCCEEDED(1),
        CANCELLED(2),
        EXPIRED(3),
        DISCARDED(4),
        /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
        FILTERED(5);

        private final int code;

        Outcome(int code) {
            this.code = code;
        }

        public short code() {
            return (short) code;
        }

        public static Outcome fromCode(short code) {
            return Checks.ofCode(values(), Outcome::code, code);
        }
    }

    private static Map<String, String> copyHeaders(@Nullable Map<String, String> headers) {
        Map<String, String> copy = headers == null ? Map.of() : new LinkedHashMap<>(headers);
        if (copy.entrySet().stream().anyMatch(entry -> entry.getKey() == null || entry.getValue() == null)) {
            throw new IllegalArgumentException("header keys and values must not be null");
        }
        return Collections.unmodifiableMap(copy);
    }
}
