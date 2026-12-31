package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/**
 * Looks at and changes what is in the queue, on every node and for tasks of any kind: {@link Varde#admin()}.
 *
 * <p>{@link #topic(TopicRef)} has what concerns one topic, {@link #tasks} what can be done to tasks, by their ids or by a
 * bounded {@link TaskSelector}, {@link #batches()} what concerns batches, {@link #cluster()} what can be read about all topics
 * and nodes, and this interface the rest:
 *
 * <pre>{@code
 * admin.topic(ORDERS).pause("the ERP is down", "kari");
 * admin.tasks(4711).cancel();
 *
 * TaskAdmin refused = admin.tasks(TaskSelector.builder(ORDERS).errorContains("Connection refused").limit(1_000).build());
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
    TaskAdmin tasks(TaskSelector selector);

    /** The batches of {@link Varde#batches()}. */
    BatchAdmin batches();

    /** Every topic and node, and the state of the queue as a whole. */
    ClusterAdmin cluster();

    // ---- one task ----

    /** The task with this id, queued or finished. */
    Optional<TaskSummary> find(long taskId);

    /**
     * Exports a self-contained repro bundle for a task (queued or retained in outcome history), including its payload,
     * headers, cursor, saved {@link Task#once} step results, signals, schedule time, batch metadata, and failed
     * attempt errors.
     *
     * <p>Does not record outbound HTTP calls or domain database reads made outside {@code task.once(...)}. Load the
     * exported JSON in {@code varde-junit} via {@code TestTask.fromExport(...)} or {@code VardeTester.seedExport(...)}.
     *
     * @return the exported bundle, or empty if the task is unknown or no longer kept
     */
    default Optional<TaskExport> exportTask(long taskId) {
        return exportTask(taskId, ExportOptions.defaults());
    }

    /**
     * As {@link #exportTask(long)}, applying {@code options} to redact sensitive headers, payload, or step state
     * before sharing or committing the bundle.
     */
    Optional<TaskExport> exportTask(long taskId, ExportOptions options);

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
     * payload's Java type. If this node has a handler for the topic, also one that it does not run, the payload has to be one
     * that its {@link PayloadCodec} can read, or this throws {@link IllegalArgumentException}; otherwise it is not checked.
     * {@link #history()} records it
     * as a revive "with a new payload".
     *
     * @return the new task id, or empty if {@code taskId} is not a dead letter
     */
    Optional<Long> reviveWithPayload(long taskId, String contentType, byte @Nullable [] newPayload);

    /**
     * Tries to decode the payloads of the tasks that {@code selector} matches in {@code scope}, as the payload type that this
     * node knows the topic by, and changes nothing. Before a deploy it tells which queued tasks the new release cannot read,
     * and before a bulk revive or replay which tasks would only fail again. The node need not run the topic's handler: one
     * that knows it as a {@linkplain Varde.Builder#producerTopic producer topic} can check it too. Pages like the other calls:
     * up to {@link TaskSelector#limit()} tasks, from {@link TaskSelector#afterTaskId()} on, whose payloads it reads at once.
     *
     * @throws IllegalStateException if this node does not know the topic, or has no codec for its payloads
     */
    List<DecodeCheck> checkDecode(SelectorScope scope, TaskSelector selector);

    /**
     * Whether a task's payload decodes ({@link #checkDecode(SelectorScope, TaskSelector)}).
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
     */
    final class ReviveOptions {

        private final @Nullable Double ratePerSecond;
        private final int burst;
        private final @Nullable Instant startAt;

        ReviveOptions(@Nullable Double ratePerSecond, int burst, @Nullable Instant startAt) {
            if (ratePerSecond != null && (!Double.isFinite(ratePerSecond) || ratePerSecond <= 0.0)) {
                throw new IllegalArgumentException("ratePerSecond must be finite and > 0: " + ratePerSecond);
            }
            if (burst < 1) {
                throw new IllegalArgumentException("burst must be >= 1: " + burst);
            }
            this.ratePerSecond = ratePerSecond;
            this.burst = burst;
            this.startAt = startAt;
        }

        /** Tasks revived per second, or {@code null} to revive immediately. */
        @JsonProperty("ratePerSecond")
        public @Nullable Double ratePerSecond() {
            return ratePerSecond;
        }

        /** Tasks released per tick when {@code ratePerSecond} is set ({@code >= 1}). */
        @JsonProperty("burst")
        public int burst() {
            return burst;
        }

        /**
         * Earliest {@code run_at} for the first revived task, or {@code null} for now; pass
         * {@link ReviveResult#nextRunAt()} from the previous page to chain multi-page revives.
         */
        @JsonProperty("startAt")
        public @Nullable Instant startAt() {
            return startAt;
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

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof ReviveOptions other
                && Objects.equals(ratePerSecond, other.ratePerSecond)
                && burst == other.burst
                && Objects.equals(startAt, other.startAt);
        }

        @Override
        public int hashCode() {
            return Objects.hash(ratePerSecond, burst, startAt);
        }

        @Override
        public String toString() {
            return "ReviveOptions["
                + "ratePerSecond=" + ratePerSecond
                + ", burst=" + burst
                + ", startAt=" + startAt
                + ']';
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
     * Replays up to {@link TaskSelector#limit()} finished tasks, the lowest ids above {@link TaskSelector#afterTaskId()} first. They
     * stay where they are, so page with {@link ReplayResult#lastTaskId()}, and bound the selection with
     * {@link TaskSelector.Builder#completedBetween(Instant, Instant) completedBetween(from, to)} so that later pages don't pick up
     * the replayed tasks when they have finished:
     *
     * <pre>{@code
     * TaskSelector sel = TaskSelector.builder(topic).completedBetween(from, to).limit(1_000).build();
     * for (ReplayResult r = admin.replay(sel); r.replayed() > 0; r = admin.replay(sel.withAfterTaskId(r.lastTaskId()))) { }
     * }</pre>
     *
     * Accepts identifier, headers, created, completed, outcome and error filters. Skips tasks whose payload is not kept.
     */
    ReplayResult replay(TaskSelector selector);

    /** How many tasks {@code selector} matches in {@code scope}, whatever its {@link TaskSelector#limit()}. */
    long count(SelectorScope scope, TaskSelector selector);

    /** Up to {@link TaskSelector#limit()} tasks that {@code selector} matches in {@code scope}, by ascending task id. */
    default List<TaskSummary> preview(SelectorScope scope, TaskSelector selector) {
        return query(scope, selector, false);
    }

    /**
     * One page of the tasks that {@code selector} matches in {@code scope}, by task id. Page with
     * {@link TaskSelector#withAfterTaskId(long)}, or with {@link TaskSelector#withBeforeTaskId(long)} when {@code descending}.
     */
    List<TaskSummary> query(SelectorScope scope, TaskSelector selector, boolean descending);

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
        DEAD_LETTER
    }

    /**
     * One failed attempt. {@code attempt} is the claim token of the failed run; {@code node} is null when the
     * node row has since been pruned. Only the latest attempt has a {@code trace}, if it was not the first or the
     * task became a dead letter: the stack trace of the exception and its causes, shortened to where each was thrown and the
     * application's own lines.
     */
    final class AttemptError {

        private final int attempt;
        private final Instant failedAt;
        private final @Nullable String node;
        private final AttemptKind kind;
        private final @Nullable String error;
        private final @Nullable String trace;

        AttemptError(
            int attempt, Instant failedAt, @Nullable String node, AttemptKind kind, @Nullable String error, @Nullable String trace
        ) {
            this.attempt = attempt;
            this.failedAt = Objects.requireNonNull(failedAt, "failedAt");
            this.node = node;
            this.kind = Objects.requireNonNull(kind, "kind");
            this.error = error;
            this.trace = trace;
        }

        @JsonProperty("attempt")
        public int attempt() {
            return attempt;
        }

        @JsonProperty("failedAt")
        public Instant failedAt() {
            return failedAt;
        }

        @JsonProperty("node")
        public @Nullable String node() {
            return node;
        }

        @JsonProperty("kind")
        public AttemptKind kind() {
            return kind;
        }

        @JsonProperty("error")
        public @Nullable String error() {
            return error;
        }

        @JsonProperty("trace")
        public @Nullable String trace() {
            return trace;
        }

        public static Builder builder(int attempt, Instant failedAt, AttemptKind kind) {
            return new Builder(attempt, failedAt, kind);
        }

        public Builder toBuilder() {
            return new Builder(attempt, failedAt, kind)
                .node(node)
                .error(error)
                .trace(trace);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof AttemptError other
                && attempt == other.attempt
                && failedAt.equals(other.failedAt)
                && Objects.equals(node, other.node)
                && kind == other.kind
                && Objects.equals(error, other.error)
                && Objects.equals(trace, other.trace);
        }

        @Override
        public int hashCode() {
            return Objects.hash(attempt, failedAt, node, kind, error, trace);
        }

        @Override
        public String toString() {
            return "AttemptError["
                + "attempt=" + attempt
                + ", failedAt=" + failedAt
                + ", node=" + node
                + ", kind=" + kind
                + ", error=" + error
                + ", trace=" + trace
                + ']';
        }

        /** Builder for {@link AttemptError}. */
        public static final class Builder {
            private final int attempt;
            private final Instant failedAt;
            private final AttemptKind kind;
            private @Nullable String node;
            private @Nullable String error;
            private @Nullable String trace;

            private Builder(int attempt, Instant failedAt, AttemptKind kind) {
                this.attempt = attempt;
                this.failedAt = Objects.requireNonNull(failedAt, "failedAt");
                this.kind = Objects.requireNonNull(kind, "kind");
            }

            public Builder node(@Nullable String node) {
                this.node = node;
                return this;
            }

            public Builder error(@Nullable String error) {
                this.error = error;
                return this;
            }

            public Builder trace(@Nullable String trace) {
                this.trace = trace;
                return this;
            }

            public AttemptError build() {
                return new AttemptError(attempt, failedAt, node, kind, error, trace);
            }
        }
    }

    /**
     * One {@code run_queue} index. {@code estimatedBloat} is the estimated dead-space fraction (0..1);
     * {@code valid} is false while a concurrent build or rebuild is incomplete or after one failed.
     */
    record IndexStats(String name, long sizeBytes, double estimatedBloat, boolean valid) {}

    /** Which tasks a {@link TaskSelector} targets during dry-run {@link #count} and {@link #preview} calls. */
    enum SelectorScope {
        /** Ready, active, and scheduled tasks in {@code varde.run_queue}. */
        QUEUE,
        /** Dead letters in {@code varde.task_outcome}. */
        DEAD_LETTER,
        /** Replayable finished tasks in {@code varde.task_outcome}, which leaves out dead letters. */
        OUTCOME
    }

    /**
     * The runtime concurrency and batch-size overrides that {@link TopicAdmin#setConcurrency} has set for a topic.
     * At least one of {@link #perNode()}, {@link #globalMax()}, or {@link #batchSize()} is non-null.
     */
    final class ConcurrencyOverride {

        /** The highest {@link #perNode()}, so that a slip of the finger does not take every node down. */
        public static final int MAX_PER_NODE = 10_000;
        /** The highest {@link #globalMax()} across all nodes handling a topic. */
        public static final int MAX_GLOBAL = 1_000_000;
        /** The highest {@link #batchSize()} claimed per round trip. */
        public static final int MAX_BATCH_SIZE = 10_000;

        private final String topic;
        private final @Nullable Integer perNode;
        private final @Nullable Integer globalMax;
        private final @Nullable Integer batchSize;
        private final Instant updatedAt;
        private final @Nullable String updatedBy;

        ConcurrencyOverride(
            String topic,
            @Nullable Integer perNode,
            @Nullable Integer globalMax,
            @Nullable Integer batchSize,
            Instant updatedAt,
            @Nullable String updatedBy
        ) {
            this.topic = Checks.notBlank(topic, "topic");
            validateValues(perNode, globalMax, batchSize);
            this.perNode = perNode;
            this.globalMax = globalMax;
            this.batchSize = batchSize;
            this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
            this.updatedBy = updatedBy;
        }

        private static void validateValues(
            @Nullable Integer perNode,
            @Nullable Integer globalMax,
            @Nullable Integer batchSize
        ) {
            if (perNode == null && globalMax == null && batchSize == null) {
                throw new IllegalArgumentException("At least one of perNode, globalMax, or batchSize must be set");
            }
            if (perNode != null && (perNode < 1 || perNode > MAX_PER_NODE)) {
                throw new IllegalArgumentException("perNode must be from 1 to " + MAX_PER_NODE
                    + ". To run no tasks at all, pause the topic");
            }
            if (globalMax != null && (globalMax < 1 || globalMax > MAX_GLOBAL)) {
                throw new IllegalArgumentException("globalMax must be from 1 to " + MAX_GLOBAL
                    + ". To run no tasks at all, pause the topic");
            }
            if (batchSize != null && (batchSize < 1 || batchSize > MAX_BATCH_SIZE)) {
                throw new IllegalArgumentException("batchSize must be from 1 to " + MAX_BATCH_SIZE);
            }
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        /** The most tasks, or batches of a batch handler, that each node runs at once; {@code null} leaves it to code. */
        @JsonProperty("perNode")
        public @Nullable Integer perNode() {
            return perNode;
        }

        /** Cluster-wide total concurrency across active nodes handling the topic; {@code null} leaves it to code. */
        @JsonProperty("globalMax")
        public @Nullable Integer globalMax() {
            return globalMax;
        }

        /** The most tasks claimed per round trip (or per batch for a batch handler); {@code null} leaves it to code. */
        @JsonProperty("batchSize")
        public @Nullable Integer batchSize() {
            return batchSize;
        }

        @JsonProperty("updatedAt")
        public Instant updatedAt() {
            return updatedAt;
        }

        @JsonProperty("updatedBy")
        public @Nullable String updatedBy() {
            return updatedBy;
        }

        public static Builder builder(String topic, Instant updatedAt) {
            return new Builder(topic, updatedAt);
        }

        public Builder toBuilder() {
            return new Builder(topic, updatedAt)
                .perNode(perNode)
                .globalMax(globalMax)
                .batchSize(batchSize)
                .updatedBy(updatedBy);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof ConcurrencyOverride other
                && topic.equals(other.topic)
                && Objects.equals(perNode, other.perNode)
                && Objects.equals(globalMax, other.globalMax)
                && Objects.equals(batchSize, other.batchSize)
                && updatedAt.equals(other.updatedAt)
                && Objects.equals(updatedBy, other.updatedBy);
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, perNode, globalMax, batchSize, updatedAt, updatedBy);
        }

        @Override
        public String toString() {
            return "ConcurrencyOverride["
                + "topic=" + topic
                + ", perNode=" + perNode
                + ", globalMax=" + globalMax
                + ", batchSize=" + batchSize
                + ", updatedAt=" + updatedAt
                + ", updatedBy=" + updatedBy
                + ']';
        }

        /** Builder for {@link ConcurrencyOverride}. */
        public static final class Builder {
            private final String topic;
            private final Instant updatedAt;
            private @Nullable Integer perNode;
            private @Nullable Integer globalMax;
            private @Nullable Integer batchSize;
            private @Nullable String updatedBy;

            private Builder(String topic, Instant updatedAt) {
                this.topic = Checks.notBlank(topic, "topic");
                this.updatedAt = Objects.requireNonNull(updatedAt, "updatedAt");
            }

            public Builder perNode(@Nullable Integer perNode) {
                this.perNode = perNode;
                return this;
            }

            public Builder globalMax(@Nullable Integer globalMax) {
                this.globalMax = globalMax;
                return this;
            }

            public Builder batchSize(@Nullable Integer batchSize) {
                this.batchSize = batchSize;
                return this;
            }

            public Builder updatedBy(@Nullable String updatedBy) {
                this.updatedBy = updatedBy;
                return this;
            }

            public ConcurrencyOverride build() {
                return new ConcurrencyOverride(topic, perNode, globalMax, batchSize, updatedAt, updatedBy);
            }
        }

        /**
         * Input specification for {@link TopicAdmin#setConcurrency(Spec)}. At least one of
         * {@code perNode}, {@code globalMax}, or {@code batchSize} must be set.
         */
        public static final class Spec {

            private final @Nullable Integer perNode;
            private final @Nullable Integer globalMax;
            private final @Nullable Integer batchSize;

            Spec(@Nullable Integer perNode, @Nullable Integer globalMax, @Nullable Integer batchSize) {
                validateValues(perNode, globalMax, batchSize);
                this.perNode = perNode;
                this.globalMax = globalMax;
                this.batchSize = batchSize;
            }

            @JsonProperty("perNode")
            public @Nullable Integer perNode() {
                return perNode;
            }

            @JsonProperty("globalMax")
            public @Nullable Integer globalMax() {
                return globalMax;
            }

            @JsonProperty("batchSize")
            public @Nullable Integer batchSize() {
                return batchSize;
            }

            public static Spec ofPerNode(int perNode) {
                return new Spec(perNode, null, null);
            }

            public static Spec ofGlobalMax(int globalMax) {
                return new Spec(null, globalMax, null);
            }

            public static Spec ofBatchSize(int batchSize) {
                return new Spec(null, null, batchSize);
            }

            public static Builder builder() {
                return new Builder();
            }

            public Builder toBuilder() {
                return new Builder()
                    .perNode(perNode)
                    .globalMax(globalMax)
                    .batchSize(batchSize);
            }

            @Override
            public boolean equals(@Nullable Object o) {
                if (this == o) {
                    return true;
                }
                return o instanceof Spec other
                    && Objects.equals(perNode, other.perNode)
                    && Objects.equals(globalMax, other.globalMax)
                    && Objects.equals(batchSize, other.batchSize);
            }

            @Override
            public int hashCode() {
                return Objects.hash(perNode, globalMax, batchSize);
            }

            @Override
            public String toString() {
                return "Spec["
                    + "perNode=" + perNode
                    + ", globalMax=" + globalMax
                    + ", batchSize=" + batchSize
                    + ']';
            }

            /** Builder for {@link Spec}. */
            public static final class Builder {
                private @Nullable Integer perNode;
                private @Nullable Integer globalMax;
                private @Nullable Integer batchSize;

                private Builder() {}

                public Builder perNode(@Nullable Integer perNode) {
                    this.perNode = perNode;
                    return this;
                }

                public Builder globalMax(@Nullable Integer globalMax) {
                    this.globalMax = globalMax;
                    return this;
                }

                public Builder batchSize(@Nullable Integer batchSize) {
                    this.batchSize = batchSize;
                    return this;
                }

                public Spec build() {
                    return new Spec(perNode, globalMax, batchSize);
                }
            }
        }
    }

    /** A task for {@link TopicAdmin#pushRaw}: what it carries is up to the caller. */
    final class ManualTask {

        private final String identifier;
        private final String contentType;
        private final byte @Nullable [] payload;
        private final Map<String, String> headers;
        private final Insertion insertion;
        private final @Nullable Instant runAt;
        private final boolean suspended;
        private final @Nullable String suspendReason;

        ManualTask(
            String identifier, @Nullable String contentType, byte @Nullable [] payload, Map<String, String> headers,
            @Nullable Insertion insertion, @Nullable Instant runAt, boolean suspended, @Nullable String suspendReason
        ) {
            this.identifier = Checks.notBlank(identifier, "identifier");
            this.contentType = contentType == null || contentType.isBlank() ? "bin" : contentType;
            this.payload = payload == null ? null : payload.clone();
            this.headers = Checks.copyHeaders(headers);
            this.insertion = insertion == null ? Insertion.APPEND : insertion;
            this.runAt = runAt;
            this.suspended = suspended;
            this.suspendReason = suspendReason;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        @JsonProperty("contentType")
        public String contentType() {
            return contentType;
        }

        @JsonProperty("payload")
        public byte @Nullable [] payload() {
            return payload == null ? null : payload.clone();
        }

        @JsonProperty("headers")
        public Map<String, String> headers() {
            return headers;
        }

        @JsonProperty("insertion")
        public Insertion insertion() {
            return insertion;
        }

        @JsonProperty("runAt")
        public @Nullable Instant runAt() {
            return runAt;
        }

        @JsonProperty("suspended")
        public boolean suspended() {
            return suspended;
        }

        @JsonProperty("suspendReason")
        public @Nullable String suspendReason() {
            return suspendReason;
        }

        public static Builder builder(String identifier) {
            return new Builder(identifier);
        }

        public Builder toBuilder() {
            return new Builder(identifier)
                .contentType(contentType)
                .payload(payload)
                .headers(headers)
                .insertion(insertion)
                .runAt(runAt)
                .suspended(suspended)
                .suspendReason(suspendReason);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof ManualTask other
                && identifier.equals(other.identifier)
                && contentType.equals(other.contentType)
                && Arrays.equals(payload, other.payload)
                && headers.equals(other.headers)
                && insertion == other.insertion
                && Objects.equals(runAt, other.runAt)
                && suspended == other.suspended
                && Objects.equals(suspendReason, other.suspendReason);
        }

        @Override
        public int hashCode() {
            int result = Objects.hash(identifier, contentType, headers, insertion, runAt, suspended, suspendReason);
            return 31 * result + Arrays.hashCode(payload);
        }

        @Override
        public String toString() {
            return "ManualTask["
                + "identifier=" + identifier
                + ", contentType=" + contentType
                + ", payload=" + Checks.size(payload)
                + ", headers=" + Checks.names(headers)
                + ", insertion=" + insertion
                + ", runAt=" + runAt
                + ", suspended=" + suspended
                + ", suspendReason=" + suspendReason
                + ']';
        }

        /** Builder for {@link ManualTask}. */
        public static final class Builder {
            private final String identifier;
            private @Nullable String contentType = "bin";
            private byte @Nullable [] payload;
            private final Map<String, String> headers = new LinkedHashMap<>();
            private Insertion insertion = Insertion.APPEND;
            private @Nullable Instant runAt;
            private boolean suspended;
            private @Nullable String suspendReason;

            private Builder(String identifier) {
                this.identifier = Checks.notBlank(identifier, "identifier");
            }

            public Builder contentType(@Nullable String contentType) {
                this.contentType = contentType;
                return this;
            }

            public Builder payload(byte @Nullable [] payload) {
                this.payload = payload == null ? null : payload.clone();
                return this;
            }

            public Builder header(String key, String value) {
                this.headers.put(key, value);
                return this;
            }

            public Builder headers(Map<String, String> headers) {
                this.headers.clear();
                this.headers.putAll(Objects.requireNonNull(headers, "headers"));
                return this;
            }

            public Builder insertion(Insertion insertion) {
                this.insertion = Objects.requireNonNull(insertion, "insertion");
                return this;
            }

            public Builder runAt(@Nullable Instant runAt) {
                this.runAt = runAt;
                return this;
            }

            public Builder suspended(boolean suspended) {
                this.suspended = suspended;
                return this;
            }

            public Builder suspended() {
                this.suspended = true;
                return this;
            }

            public Builder suspended(@Nullable String reason) {
                this.suspended = true;
                this.suspendReason = reason;
                return this;
            }

            public Builder suspendReason(@Nullable String suspendReason) {
                this.suspendReason = suspendReason;
                return this;
            }

            public ManualTask build() {
                return new ManualTask(identifier, contentType, payload, headers, insertion, runAt, suspended, suspendReason);
            }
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
     * Result of {@link #replay(TaskSelector)}: how many tasks were replayed, and the highest original task id replayed
     * (the cursor for the next page, or {@link TaskSelector#afterTaskId()} when nothing matched).
     */
    record ReplayResult(int replayed, long lastTaskId) {}

    /**
     * What one topic's queue looked like at one moment.
     */
    final class TopicQueueSnapshot {

        private final String topic;
        private final long ready;
        private final long active;
        private final long scheduled;
        private final long deadLetter;
        private final long failing;
        private final @Nullable Instant oldestReadyAt;
        private final @Nullable Instant oldestFailingAt;
        private final Instant takenAt;
        private final long suspended;

        TopicQueueSnapshot(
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
            this.topic = Objects.requireNonNull(topic, "topic");
            this.ready = ready;
            this.active = active;
            this.scheduled = scheduled;
            this.deadLetter = deadLetter;
            this.failing = failing;
            this.oldestReadyAt = oldestReadyAt;
            this.oldestFailingAt = oldestFailingAt;
            this.takenAt = Objects.requireNonNull(takenAt, "takenAt");
            this.suspended = suspended;
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("ready")
        public long ready() {
            return ready;
        }

        @JsonProperty("active")
        public long active() {
            return active;
        }

        @JsonProperty("scheduled")
        public long scheduled() {
            return scheduled;
        }

        @JsonProperty("deadLetter")
        public long deadLetter() {
            return deadLetter;
        }

        /** Tasks in the queue that have failed at least once. Dead letters only count in {@code deadLetter}. */
        @JsonProperty("failing")
        public long failing() {
            return failing;
        }

        /** When the ready task that has waited the longest became due, or null if none is ready. */
        @JsonProperty("oldestReadyAt")
        public @Nullable Instant oldestReadyAt() {
            return oldestReadyAt;
        }

        /** When the {@code failing} task that has failed the longest did so for the first time, or null. */
        @JsonProperty("oldestFailingAt")
        public @Nullable Instant oldestFailingAt() {
            return oldestFailingAt;
        }

        @JsonProperty("takenAt")
        public Instant takenAt() {
            return takenAt;
        }

        @JsonProperty("suspended")
        public long suspended() {
            return suspended;
        }

        public static Builder builder(String topic, Instant takenAt) {
            return new Builder(topic, takenAt);
        }

        public Builder toBuilder() {
            return new Builder(topic, takenAt)
                .ready(ready)
                .active(active)
                .scheduled(scheduled)
                .deadLetter(deadLetter)
                .failing(failing)
                .oldestReadyAt(oldestReadyAt)
                .oldestFailingAt(oldestFailingAt)
                .suspended(suspended);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof TopicQueueSnapshot other
                && topic.equals(other.topic)
                && ready == other.ready
                && active == other.active
                && scheduled == other.scheduled
                && deadLetter == other.deadLetter
                && failing == other.failing
                && Objects.equals(oldestReadyAt, other.oldestReadyAt)
                && Objects.equals(oldestFailingAt, other.oldestFailingAt)
                && takenAt.equals(other.takenAt)
                && suspended == other.suspended;
        }

        @Override
        public int hashCode() {
            return Objects.hash(topic, ready, active, scheduled, deadLetter, failing,
                oldestReadyAt, oldestFailingAt, takenAt, suspended);
        }

        @Override
        public String toString() {
            return "TopicQueueSnapshot["
                + "topic=" + topic
                + ", ready=" + ready
                + ", active=" + active
                + ", scheduled=" + scheduled
                + ", deadLetter=" + deadLetter
                + ", failing=" + failing
                + ", oldestReadyAt=" + oldestReadyAt
                + ", oldestFailingAt=" + oldestFailingAt
                + ", takenAt=" + takenAt
                + ", suspended=" + suspended
                + ']';
        }

        /** Builder for {@link TopicQueueSnapshot}. */
        public static final class Builder {
            private final String topic;
            private final Instant takenAt;
            private long ready;
            private long active;
            private long scheduled;
            private long deadLetter;
            private long failing;
            private @Nullable Instant oldestReadyAt;
            private @Nullable Instant oldestFailingAt;
            private long suspended;

            private Builder(String topic, Instant takenAt) {
                this.topic = Objects.requireNonNull(topic, "topic");
                this.takenAt = Objects.requireNonNull(takenAt, "takenAt");
            }

            public Builder ready(long ready) {
                this.ready = ready;
                return this;
            }

            public Builder active(long active) {
                this.active = active;
                return this;
            }

            public Builder scheduled(long scheduled) {
                this.scheduled = scheduled;
                return this;
            }

            public Builder deadLetter(long deadLetter) {
                this.deadLetter = deadLetter;
                return this;
            }

            public Builder failing(long failing) {
                this.failing = failing;
                return this;
            }

            public Builder oldestReadyAt(@Nullable Instant oldestReadyAt) {
                this.oldestReadyAt = oldestReadyAt;
                return this;
            }

            public Builder oldestFailingAt(@Nullable Instant oldestFailingAt) {
                this.oldestFailingAt = oldestFailingAt;
                return this;
            }

            public Builder suspended(long suspended) {
                this.suspended = suspended;
                return this;
            }

            public TopicQueueSnapshot build() {
                return new TopicQueueSnapshot(topic, ready, active, scheduled, deadLetter, failing,
                    oldestReadyAt, oldestFailingAt, takenAt, suspended);
            }
        }
    }

    /** Unified task inspection view across queue, dead letters, and completed outcomes. */
    final class TaskSummary {

        private final long taskId;
        private final String topic;
        private final String identifier;
        private final String state;
        private final int claims;
        private final int failures;
        private final @Nullable Long parentId;
        private final @Nullable Long rootId;
        private final Instant createdAt;
        private final @Nullable Instant completedAt;
        private final @Nullable String lastError;
        private final Map<String, String> headers;
        private final @Nullable String discardReason;
        private final @Nullable String discardedBy;

        TaskSummary(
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
            this.taskId = taskId;
            this.topic = Objects.requireNonNull(topic, "topic");
            this.identifier = Objects.requireNonNull(identifier, "identifier");
            this.state = Objects.requireNonNull(state, "state");
            this.claims = claims;
            this.failures = failures;
            this.parentId = parentId;
            this.rootId = rootId;
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
            this.completedAt = completedAt;
            this.lastError = lastError;
            this.headers = Checks.copyHeaders(headers);
            this.discardReason = discardReason;
            this.discardedBy = discardedBy;
        }

        @JsonProperty("taskId")
        public long taskId() {
            return taskId;
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        @JsonProperty("state")
        public String state() {
            return state;
        }

        @JsonProperty("claims")
        public int claims() {
            return claims;
        }

        @JsonProperty("failures")
        public int failures() {
            return failures;
        }

        @JsonProperty("parentId")
        public @Nullable Long parentId() {
            return parentId;
        }

        @JsonProperty("rootId")
        public @Nullable Long rootId() {
            return rootId;
        }

        @JsonProperty("createdAt")
        public Instant createdAt() {
            return createdAt;
        }

        @JsonProperty("completedAt")
        public @Nullable Instant completedAt() {
            return completedAt;
        }

        @JsonProperty("lastError")
        public @Nullable String lastError() {
            return lastError;
        }

        @JsonProperty("headers")
        public Map<String, String> headers() {
            return headers;
        }

        @JsonProperty("discardReason")
        public @Nullable String discardReason() {
            return discardReason;
        }

        @JsonProperty("discardedBy")
        public @Nullable String discardedBy() {
            return discardedBy;
        }

        /** Alias for {@link #lastError()} when carrying {@link Decision#success(String)} detail or filter/suspend reason. */
        public @Nullable String detail() {
            return lastError;
        }

        public static Builder builder(long taskId, String topic, String identifier, String state, Instant createdAt) {
            return new Builder(taskId, topic, identifier, state, createdAt);
        }

        public Builder toBuilder() {
            return new Builder(taskId, topic, identifier, state, createdAt)
                .claims(claims)
                .failures(failures)
                .parentId(parentId)
                .rootId(rootId)
                .completedAt(completedAt)
                .lastError(lastError)
                .headers(headers)
                .discardReason(discardReason)
                .discardedBy(discardedBy);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof TaskSummary other
                && taskId == other.taskId
                && topic.equals(other.topic)
                && identifier.equals(other.identifier)
                && state.equals(other.state)
                && claims == other.claims
                && failures == other.failures
                && Objects.equals(parentId, other.parentId)
                && Objects.equals(rootId, other.rootId)
                && createdAt.equals(other.createdAt)
                && Objects.equals(completedAt, other.completedAt)
                && Objects.equals(lastError, other.lastError)
                && headers.equals(other.headers)
                && Objects.equals(discardReason, other.discardReason)
                && Objects.equals(discardedBy, other.discardedBy);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskId, topic, identifier, state, claims, failures, parentId, rootId,
                createdAt, completedAt, lastError, headers, discardReason, discardedBy);
        }

        @Override
        public String toString() {
            return "TaskSummary["
                + "taskId=" + taskId
                + ", topic=" + topic
                + ", identifier=" + identifier
                + ", state=" + state
                + ", claims=" + claims
                + ", failures=" + failures
                + ", parentId=" + parentId
                + ", rootId=" + rootId
                + ", createdAt=" + createdAt
                + ", completedAt=" + completedAt
                + ", lastError=" + lastError
                + ", headers=" + Checks.names(headers)
                + ", discardReason=" + discardReason
                + ", discardedBy=" + discardedBy
                + ']';
        }

        /** Builder for {@link TaskSummary}. */
        public static final class Builder {
            private final long taskId;
            private final String topic;
            private final String identifier;
            private final String state;
            private final Instant createdAt;
            private int claims;
            private int failures;
            private @Nullable Long parentId;
            private @Nullable Long rootId;
            private @Nullable Instant completedAt;
            private @Nullable String lastError;
            private Map<String, String> headers = Map.of();
            private @Nullable String discardReason;
            private @Nullable String discardedBy;

            private Builder(long taskId, String topic, String identifier, String state, Instant createdAt) {
                this.taskId = taskId;
                this.topic = Objects.requireNonNull(topic, "topic");
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.state = Objects.requireNonNull(state, "state");
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
            }

            public Builder claims(int claims) {
                this.claims = claims;
                return this;
            }

            public Builder failures(int failures) {
                this.failures = failures;
                return this;
            }

            public Builder parentId(@Nullable Long parentId) {
                this.parentId = parentId;
                return this;
            }

            public Builder rootId(@Nullable Long rootId) {
                this.rootId = rootId;
                return this;
            }

            public Builder completedAt(@Nullable Instant completedAt) {
                this.completedAt = completedAt;
                return this;
            }

            public Builder lastError(@Nullable String lastError) {
                this.lastError = lastError;
                return this;
            }

            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            public Builder discardReason(@Nullable String discardReason) {
                this.discardReason = discardReason;
                return this;
            }

            public Builder discardedBy(@Nullable String discardedBy) {
                this.discardedBy = discardedBy;
                return this;
            }

            public TaskSummary build() {
                return new TaskSummary(taskId, topic, identifier, state, claims, failures, parentId, rootId,
                    createdAt, completedAt, lastError, headers, discardReason, discardedBy);
            }
        }
    }

    /** Topic metadata and cluster-wide pause status. */
    final class TopicInfo {

        private final String name;
        private final Ordering ordering;
        private final Retention retention;
        private final @Nullable Instant pausedAt;
        private final boolean processingLocally;
        private final @Nullable String pausedReason;
        private final @Nullable String pausedBy;
        private final LaneBlocking laneBlocking;

        TopicInfo(
            String name,
            Ordering ordering,
            Retention retention,
            @Nullable Instant pausedAt,
            boolean processingLocally,
            @Nullable String pausedReason,
            @Nullable String pausedBy,
            LaneBlocking laneBlocking
        ) {
            this.name = Objects.requireNonNull(name, "name");
            this.ordering = Objects.requireNonNull(ordering, "ordering");
            this.retention = Objects.requireNonNull(retention, "retention");
            this.pausedAt = pausedAt;
            this.processingLocally = processingLocally;
            this.pausedReason = pausedReason;
            this.pausedBy = pausedBy;
            this.laneBlocking = Objects.requireNonNull(laneBlocking, "laneBlocking");
        }

        @JsonProperty("name")
        public String name() {
            return name;
        }

        @JsonProperty("ordering")
        public Ordering ordering() {
            return ordering;
        }

        @JsonProperty("retention")
        public Retention retention() {
            return retention;
        }

        @JsonProperty("pausedAt")
        public @Nullable Instant pausedAt() {
            return pausedAt;
        }

        @JsonProperty("processingLocally")
        public boolean processingLocally() {
            return processingLocally;
        }

        @JsonProperty("pausedReason")
        public @Nullable String pausedReason() {
            return pausedReason;
        }

        @JsonProperty("pausedBy")
        public @Nullable String pausedBy() {
            return pausedBy;
        }

        @JsonProperty("laneBlocking")
        public LaneBlocking laneBlocking() {
            return laneBlocking;
        }

        public boolean paused() {
            return pausedAt != null;
        }

        public static Builder builder(String name, Ordering ordering, Retention retention) {
            return new Builder(name, ordering, retention);
        }

        public Builder toBuilder() {
            return new Builder(name, ordering, retention)
                .pausedAt(pausedAt)
                .processingLocally(processingLocally)
                .pausedReason(pausedReason)
                .pausedBy(pausedBy)
                .laneBlocking(laneBlocking);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof TopicInfo other
                && name.equals(other.name)
                && ordering == other.ordering
                && retention.equals(other.retention)
                && Objects.equals(pausedAt, other.pausedAt)
                && processingLocally == other.processingLocally
                && Objects.equals(pausedReason, other.pausedReason)
                && Objects.equals(pausedBy, other.pausedBy)
                && laneBlocking == other.laneBlocking;
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, ordering, retention, pausedAt, processingLocally, pausedReason, pausedBy, laneBlocking);
        }

        @Override
        public String toString() {
            return "TopicInfo["
                + "name=" + name
                + ", ordering=" + ordering
                + ", retention=" + retention
                + ", pausedAt=" + pausedAt
                + ", processingLocally=" + processingLocally
                + ", pausedReason=" + pausedReason
                + ", pausedBy=" + pausedBy
                + ", laneBlocking=" + laneBlocking
                + ']';
        }

        /** Builder for {@link TopicInfo}. */
        public static final class Builder {
            private final String name;
            private final Ordering ordering;
            private final Retention retention;
            private @Nullable Instant pausedAt;
            private boolean processingLocally;
            private @Nullable String pausedReason;
            private @Nullable String pausedBy;
            private LaneBlocking laneBlocking = LaneBlocking.NONE;

            private Builder(String name, Ordering ordering, Retention retention) {
                this.name = Objects.requireNonNull(name, "name");
                this.ordering = Objects.requireNonNull(ordering, "ordering");
                this.retention = Objects.requireNonNull(retention, "retention");
            }

            public Builder pausedAt(@Nullable Instant pausedAt) {
                this.pausedAt = pausedAt;
                return this;
            }

            public Builder processingLocally(boolean processingLocally) {
                this.processingLocally = processingLocally;
                return this;
            }

            public Builder pausedReason(@Nullable String pausedReason) {
                this.pausedReason = pausedReason;
                return this;
            }

            public Builder pausedBy(@Nullable String pausedBy) {
                this.pausedBy = pausedBy;
                return this;
            }

            public Builder laneBlocking(LaneBlocking laneBlocking) {
                this.laneBlocking = Objects.requireNonNull(laneBlocking, "laneBlocking");
                return this;
            }

            public TopicInfo build() {
                return new TopicInfo(name, ordering, retention, pausedAt, processingLocally, pausedReason, pausedBy, laneBlocking);
            }
        }
    }

    /**
     * A node that runs tasks, from {@code varde.node}: its lease, whether it is alive, and the topics it runs. Producer-only
     * nodes have no row, so they are not listed.
     */
    final class NodeInfo {

        private final long id;
        private final String name;
        private final Instant startedAt;
        private final Instant heartbeatAt;
        private final Instant expiresAt;
        private final @Nullable Instant stoppedAt;
        private final boolean alive;
        private final List<String> topics;

        NodeInfo(
            long id,
            String name,
            Instant startedAt,
            Instant heartbeatAt,
            Instant expiresAt,
            @Nullable Instant stoppedAt,
            boolean alive,
            List<String> topics
        ) {
            this.id = id;
            this.name = Objects.requireNonNull(name, "name");
            this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
            this.heartbeatAt = Objects.requireNonNull(heartbeatAt, "heartbeatAt");
            this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
            this.stoppedAt = stoppedAt;
            this.alive = alive;
            this.topics = List.copyOf(topics);
        }

        @JsonProperty("id")
        public long id() {
            return id;
        }

        @JsonProperty("name")
        public String name() {
            return name;
        }

        @JsonProperty("startedAt")
        public Instant startedAt() {
            return startedAt;
        }

        @JsonProperty("heartbeatAt")
        public Instant heartbeatAt() {
            return heartbeatAt;
        }

        @JsonProperty("expiresAt")
        public Instant expiresAt() {
            return expiresAt;
        }

        @JsonProperty("stoppedAt")
        public @Nullable Instant stoppedAt() {
            return stoppedAt;
        }

        @JsonProperty("alive")
        public boolean alive() {
            return alive;
        }

        /**
         * The names of the topics it runs, in order: those it has handlers for, less what its
         * {@code includeTopics} and {@code excludeTopics} leave out.
         */
        @JsonProperty("topics")
        public List<String> topics() {
            return topics;
        }

        public static Builder builder(long id, String name, Instant startedAt, Instant heartbeatAt, Instant expiresAt) {
            return new Builder(id, name, startedAt, heartbeatAt, expiresAt);
        }

        public Builder toBuilder() {
            return new Builder(id, name, startedAt, heartbeatAt, expiresAt)
                .stoppedAt(stoppedAt)
                .alive(alive)
                .topics(topics);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof NodeInfo other
                && id == other.id
                && name.equals(other.name)
                && startedAt.equals(other.startedAt)
                && heartbeatAt.equals(other.heartbeatAt)
                && expiresAt.equals(other.expiresAt)
                && Objects.equals(stoppedAt, other.stoppedAt)
                && alive == other.alive
                && topics.equals(other.topics);
        }

        @Override
        public int hashCode() {
            return Objects.hash(id, name, startedAt, heartbeatAt, expiresAt, stoppedAt, alive, topics);
        }

        @Override
        public String toString() {
            return "NodeInfo["
                + "id=" + id
                + ", name=" + name
                + ", startedAt=" + startedAt
                + ", heartbeatAt=" + heartbeatAt
                + ", expiresAt=" + expiresAt
                + ", stoppedAt=" + stoppedAt
                + ", alive=" + alive
                + ", topics=" + topics
                + ']';
        }

        /** Builder for {@link NodeInfo}. */
        public static final class Builder {
            private final long id;
            private final String name;
            private final Instant startedAt;
            private final Instant heartbeatAt;
            private final Instant expiresAt;
            private @Nullable Instant stoppedAt;
            private boolean alive;
            private List<String> topics = List.of();

            private Builder(long id, String name, Instant startedAt, Instant heartbeatAt, Instant expiresAt) {
                this.id = id;
                this.name = Objects.requireNonNull(name, "name");
                this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
                this.heartbeatAt = Objects.requireNonNull(heartbeatAt, "heartbeatAt");
                this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
            }

            public Builder stoppedAt(@Nullable Instant stoppedAt) {
                this.stoppedAt = stoppedAt;
                return this;
            }

            public Builder alive(boolean alive) {
                this.alive = alive;
                return this;
            }

            public Builder topics(List<String> topics) {
                this.topics = Objects.requireNonNull(topics, "topics");
                return this;
            }

            public NodeInfo build() {
                return new NodeInfo(id, name, startedAt, heartbeatAt, expiresAt, stoppedAt, alive, topics);
            }
        }
    }

    /** State of a task that is still in {@code varde.run_queue}. */
    enum QueueState {
        READY,
        ACTIVE,
        /** Delayed, retrying after a failure, or postponed with {@link Decision#later}. */
        SCHEDULED,
        /** Parked via {@link Decision#suspend}, {@link TaskDraft.Builder#suspended}, or {@link TaskAdmin#suspend}. */
        SUSPENDED
    }

    /**
     * A ready, scheduled, suspended, or active task in {@code varde.run_queue}. An active one carries its cancel request
     * and the progress it last reported ({@link Task#reportProgress(int, String)}): at once on the node that runs it, a
     * heartbeat later on the others.
     */
    final class QueuedTask {

        private final long taskId;
        private final String topic;
        private final String identifier;
        private final QueueState state;
        private final int priority;
        private final int claims;
        private final int failures;
        private final Instant createdAt;
        private final Instant runAt;
        private final @Nullable Instant expiresAt;
        private final @Nullable String nodeName;
        private final @Nullable Instant cancelRequestedAt;
        private final @Nullable String suspendReason;
        private final @Nullable TaskProgress progress;

        QueuedTask(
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
        ) {
            this.taskId = taskId;
            this.topic = Objects.requireNonNull(topic, "topic");
            this.identifier = Objects.requireNonNull(identifier, "identifier");
            this.state = Objects.requireNonNull(state, "state");
            this.priority = priority;
            this.claims = claims;
            this.failures = failures;
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
            this.runAt = Objects.requireNonNull(runAt, "runAt");
            this.expiresAt = expiresAt;
            this.nodeName = nodeName;
            this.cancelRequestedAt = cancelRequestedAt;
            this.suspendReason = suspendReason;
            this.progress = progress;
        }

        @JsonProperty("taskId")
        public long taskId() {
            return taskId;
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        @JsonProperty("state")
        public QueueState state() {
            return state;
        }

        @JsonProperty("priority")
        public int priority() {
            return priority;
        }

        @JsonProperty("claims")
        public int claims() {
            return claims;
        }

        @JsonProperty("failures")
        public int failures() {
            return failures;
        }

        @JsonProperty("createdAt")
        public Instant createdAt() {
            return createdAt;
        }

        @JsonProperty("runAt")
        public Instant runAt() {
            return runAt;
        }

        @JsonProperty("expiresAt")
        public @Nullable Instant expiresAt() {
            return expiresAt;
        }

        @JsonProperty("nodeName")
        public @Nullable String nodeName() {
            return nodeName;
        }

        @JsonProperty("cancelRequestedAt")
        public @Nullable Instant cancelRequestedAt() {
            return cancelRequestedAt;
        }

        @JsonProperty("suspendReason")
        public @Nullable String suspendReason() {
            return suspendReason;
        }

        @JsonProperty("progress")
        public @Nullable TaskProgress progress() {
            return progress;
        }

        public static Builder builder(
            long taskId, String topic, String identifier, QueueState state, Instant createdAt, Instant runAt
        ) {
            return new Builder(taskId, topic, identifier, state, createdAt, runAt);
        }

        public Builder toBuilder() {
            return new Builder(taskId, topic, identifier, state, createdAt, runAt)
                .priority(priority)
                .claims(claims)
                .failures(failures)
                .expiresAt(expiresAt)
                .nodeName(nodeName)
                .cancelRequestedAt(cancelRequestedAt)
                .suspendReason(suspendReason)
                .progress(progress);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof QueuedTask other
                && taskId == other.taskId
                && topic.equals(other.topic)
                && identifier.equals(other.identifier)
                && state == other.state
                && priority == other.priority
                && claims == other.claims
                && failures == other.failures
                && createdAt.equals(other.createdAt)
                && runAt.equals(other.runAt)
                && Objects.equals(expiresAt, other.expiresAt)
                && Objects.equals(nodeName, other.nodeName)
                && Objects.equals(cancelRequestedAt, other.cancelRequestedAt)
                && Objects.equals(suspendReason, other.suspendReason)
                && Objects.equals(progress, other.progress);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskId, topic, identifier, state, priority, claims, failures,
                createdAt, runAt, expiresAt, nodeName, cancelRequestedAt, suspendReason, progress);
        }

        @Override
        public String toString() {
            return "QueuedTask["
                + "taskId=" + taskId
                + ", topic=" + topic
                + ", identifier=" + identifier
                + ", state=" + state
                + ", priority=" + priority
                + ", claims=" + claims
                + ", failures=" + failures
                + ", createdAt=" + createdAt
                + ", runAt=" + runAt
                + ", expiresAt=" + expiresAt
                + ", nodeName=" + nodeName
                + ", cancelRequestedAt=" + cancelRequestedAt
                + ", suspendReason=" + suspendReason
                + ", progress=" + progress
                + ']';
        }

        /** Builder for {@link QueuedTask}. */
        public static final class Builder {
            private final long taskId;
            private final String topic;
            private final String identifier;
            private final QueueState state;
            private final Instant createdAt;
            private final Instant runAt;
            private int priority;
            private int claims;
            private int failures;
            private @Nullable Instant expiresAt;
            private @Nullable String nodeName;
            private @Nullable Instant cancelRequestedAt;
            private @Nullable String suspendReason;
            private @Nullable TaskProgress progress;

            private Builder(
                long taskId, String topic, String identifier, QueueState state, Instant createdAt, Instant runAt
            ) {
                this.taskId = taskId;
                this.topic = Objects.requireNonNull(topic, "topic");
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.state = Objects.requireNonNull(state, "state");
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
                this.runAt = Objects.requireNonNull(runAt, "runAt");
            }

            public Builder priority(int priority) {
                this.priority = priority;
                return this;
            }

            public Builder claims(int claims) {
                this.claims = claims;
                return this;
            }

            public Builder failures(int failures) {
                this.failures = failures;
                return this;
            }

            public Builder expiresAt(@Nullable Instant expiresAt) {
                this.expiresAt = expiresAt;
                return this;
            }

            public Builder nodeName(@Nullable String nodeName) {
                this.nodeName = nodeName;
                return this;
            }

            public Builder cancelRequestedAt(@Nullable Instant cancelRequestedAt) {
                this.cancelRequestedAt = cancelRequestedAt;
                return this;
            }

            public Builder suspendReason(@Nullable String suspendReason) {
                this.suspendReason = suspendReason;
                return this;
            }

            public Builder progress(@Nullable TaskProgress progress) {
                this.progress = progress;
                return this;
            }

            public QueuedTask build() {
                return new QueuedTask(taskId, topic, identifier, state, priority, claims, failures,
                    createdAt, runAt, expiresAt, nodeName, cancelRequestedAt, suspendReason, progress);
            }
        }
    }

    /** A dead letter, with its payload ({@link TopicAdmin#deadLetters}). */
    @JsonPropertyOrder({
        "taskId", "topic", "identifier", "claims", "failures", "createdAt", "deadAt", "contentType", "payload",
        "headers", "lastError"
    })
    final class DeadLetterTask {

        private final long taskId;
        private final String topic;
        private final String identifier;
        private final int claims;
        private final int failures;
        private final Instant createdAt;
        private final Instant deadAt;
        private final String contentType;
        private final byte @Nullable [] payload;
        private final Map<String, String> headers;
        private final @Nullable String lastError;

        private DeadLetterTask(Builder b) {
            this.taskId = b.taskId;
            this.topic = b.topic;
            this.identifier = b.identifier;
            this.claims = b.claims;
            this.failures = b.failures;
            this.createdAt = b.createdAt;
            this.deadAt = b.deadAt;
            this.contentType = b.contentType;
            this.payload = b.payload;
            this.headers = Checks.copyHeaders(b.headers);
            this.lastError = b.lastError;
        }

        @JsonProperty("taskId")
        public long taskId() {
            return taskId;
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        @JsonProperty("claims")
        public int claims() {
            return claims;
        }

        @JsonProperty("failures")
        public int failures() {
            return failures;
        }

        @JsonProperty("createdAt")
        public Instant createdAt() {
            return createdAt;
        }

        @JsonProperty("deadAt")
        public Instant deadAt() {
            return deadAt;
        }

        @JsonProperty("contentType")
        public String contentType() {
            return contentType;
        }

        @JsonProperty("payload")
        public byte @Nullable [] payload() {
            return payload == null ? null : payload.clone();
        }

        @JsonProperty("headers")
        public Map<String, String> headers() {
            return headers;
        }

        @JsonProperty("lastError")
        public @Nullable String lastError() {
            return lastError;
        }

        public static Builder builder(long taskId, String topic, String identifier, Instant createdAt, Instant deadAt) {
            return new Builder(taskId, topic, identifier, createdAt, deadAt);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof DeadLetterTask other
                && taskId == other.taskId
                && topic.equals(other.topic)
                && identifier.equals(other.identifier)
                && claims == other.claims
                && failures == other.failures
                && createdAt.equals(other.createdAt)
                && deadAt.equals(other.deadAt)
                && contentType.equals(other.contentType)
                && Arrays.equals(payload, other.payload)
                && headers.equals(other.headers)
                && Objects.equals(lastError, other.lastError);
        }

        @Override
        public int hashCode() {
            return 31 * Objects.hash(taskId, topic, identifier, claims, failures, createdAt, deadAt,
                contentType, headers, lastError) + Arrays.hashCode(payload);
        }

        @Override
        public String toString() {
            return "DeadLetterTask["
                + "taskId=" + taskId
                + ", topic=" + topic
                + ", identifier=" + identifier
                + ", claims=" + claims
                + ", failures=" + failures
                + ", createdAt=" + createdAt
                + ", deadAt=" + deadAt
                + ", contentType=" + contentType
                + ", payload=" + Checks.size(payload)
                + ", headers=" + Checks.names(headers)
                + ", lastError=" + lastError
                + ']';
        }

        /** Builder for {@link DeadLetterTask}. */
        public static final class Builder {

            private final long taskId;
            private final String topic;
            private final String identifier;
            private int claims;
            private int failures;
            private final Instant createdAt;
            private final Instant deadAt;
            private String contentType = "bin";
            private byte @Nullable [] payload;
            private Map<String, String> headers = Map.of();
            private @Nullable String lastError;

            private Builder(long taskId, String topic, String identifier, Instant createdAt, Instant deadAt) {
                this.taskId = taskId;
                this.topic = Objects.requireNonNull(topic, "topic");
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
                this.deadAt = Objects.requireNonNull(deadAt, "deadAt");
            }

            public Builder claims(int claims) {
                this.claims = claims;
                return this;
            }

            public Builder failures(int failures) {
                this.failures = failures;
                return this;
            }

            public Builder contentType(String contentType) {
                this.contentType = Objects.requireNonNull(contentType, "contentType");
                return this;
            }

            public Builder payload(byte @Nullable [] payload) {
                this.payload = payload == null ? null : payload.clone();
                return this;
            }

            public Builder headers(Map<String, String> headers) {
                this.headers = Objects.requireNonNull(headers, "headers");
                return this;
            }

            public Builder lastError(@Nullable String lastError) {
                this.lastError = lastError;
                return this;
            }

            public DeadLetterTask build() {
                return new DeadLetterTask(this);
            }
        }
    }

    /** A task that is finished ({@link TopicAdmin#outcomes}). */
    @JsonPropertyOrder({
        "taskId", "topic", "identifier", "outcome", "claims", "failures", "createdAt", "completedAt", "lastError",
        "discardReason", "discardedBy"
    })
    final class CompletedTask {

        private final long taskId;
        private final String topic;
        private final String identifier;
        private final Outcome outcome;
        private final int claims;
        private final int failures;
        private final Instant createdAt;
        private final Instant completedAt;
        private final @Nullable String lastError;
        private final @Nullable String discardReason;
        private final @Nullable String discardedBy;

        private CompletedTask(Builder b) {
            this.taskId = b.taskId;
            this.topic = b.topic;
            this.identifier = b.identifier;
            this.outcome = b.outcome;
            this.claims = b.claims;
            this.failures = b.failures;
            this.createdAt = b.createdAt;
            this.completedAt = b.completedAt;
            this.lastError = b.lastError;
            this.discardReason = b.discardReason;
            this.discardedBy = b.discardedBy;
        }

        @JsonProperty("taskId")
        public long taskId() {
            return taskId;
        }

        @JsonProperty("topic")
        public String topic() {
            return topic;
        }

        @JsonProperty("identifier")
        public String identifier() {
            return identifier;
        }

        @JsonProperty("outcome")
        public Outcome outcome() {
            return outcome;
        }

        @JsonProperty("claims")
        public int claims() {
            return claims;
        }

        @JsonProperty("failures")
        public int failures() {
            return failures;
        }

        @JsonProperty("createdAt")
        public Instant createdAt() {
            return createdAt;
        }

        @JsonProperty("completedAt")
        public Instant completedAt() {
            return completedAt;
        }

        @JsonProperty("lastError")
        public @Nullable String lastError() {
            return lastError;
        }

        @JsonProperty("discardReason")
        public @Nullable String discardReason() {
            return discardReason;
        }

        @JsonProperty("discardedBy")
        public @Nullable String discardedBy() {
            return discardedBy;
        }

        /** Alias for {@link #lastError()} when carrying {@link Decision#success(String)} detail or filter reason. */
        public @Nullable String detail() {
            return lastError;
        }

        public static Builder builder(long taskId, String topic, String identifier, Outcome outcome, Instant createdAt, Instant completedAt) {
            return new Builder(taskId, topic, identifier, outcome, createdAt, completedAt);
        }

        @Override
        public boolean equals(@Nullable Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof CompletedTask other
                && taskId == other.taskId
                && topic.equals(other.topic)
                && identifier.equals(other.identifier)
                && outcome == other.outcome
                && claims == other.claims
                && failures == other.failures
                && createdAt.equals(other.createdAt)
                && completedAt.equals(other.completedAt)
                && Objects.equals(lastError, other.lastError)
                && Objects.equals(discardReason, other.discardReason)
                && Objects.equals(discardedBy, other.discardedBy);
        }

        @Override
        public int hashCode() {
            return Objects.hash(taskId, topic, identifier, outcome, claims, failures, createdAt,
                completedAt, lastError, discardReason, discardedBy);
        }

        @Override
        public String toString() {
            return "CompletedTask["
                + "taskId=" + taskId
                + ", topic=" + topic
                + ", identifier=" + identifier
                + ", outcome=" + outcome
                + ", claims=" + claims
                + ", failures=" + failures
                + ", createdAt=" + createdAt
                + ", completedAt=" + completedAt
                + ", lastError=" + lastError
                + ", discardReason=" + discardReason
                + ", discardedBy=" + discardedBy
                + ']';
        }

        /** Builder for {@link CompletedTask}. */
        public static final class Builder {

            private final long taskId;
            private final String topic;
            private final String identifier;
            private final Outcome outcome;
            private int claims;
            private int failures;
            private final Instant createdAt;
            private final Instant completedAt;
            private @Nullable String lastError;
            private @Nullable String discardReason;
            private @Nullable String discardedBy;

            private Builder(
                long taskId, String topic, String identifier, Outcome outcome, Instant createdAt, Instant completedAt
            ) {
                this.taskId = taskId;
                this.topic = Objects.requireNonNull(topic, "topic");
                this.identifier = Objects.requireNonNull(identifier, "identifier");
                this.outcome = Objects.requireNonNull(outcome, "outcome");
                this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
                this.completedAt = Objects.requireNonNull(completedAt, "completedAt");
            }

            public Builder claims(int claims) {
                this.claims = claims;
                return this;
            }

            public Builder failures(int failures) {
                this.failures = failures;
                return this;
            }

            public Builder lastError(@Nullable String lastError) {
                this.lastError = lastError;
                return this;
            }

            public Builder discardReason(@Nullable String discardReason) {
                this.discardReason = discardReason;
                return this;
            }

            public Builder discardedBy(@Nullable String discardedBy) {
                this.discardedBy = discardedBy;
                return this;
            }

            public CompletedTask build() {
                return new CompletedTask(this);
            }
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
        SUCCEEDED,
        CANCELLED,
        EXPIRED,
        DISCARDED,
        /** {@link Decision#filtered}: finished without doing its work; the reason is in {@code lastError}. */
        FILTERED
    }
}
