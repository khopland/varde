package io.github.khopland.varde;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.VardeAdmin.Outcome;
import io.github.khopland.varde.VardeAdmin.QueueState;

import org.jspecify.annotations.Nullable;

/**
 * Some of one topic's tasks, for {@link VardeAdmin#tasks(TaskSelector)}, {@link VardeAdmin#replay(TaskSelector)} and the
 * queries.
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
public final class TaskSelector {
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

    TaskSelector(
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
        this.headers = Checks.copyHeaders(headers);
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

    /** Only tasks with a larger task id (keyset cursor for {@link VardeAdmin#replay(TaskSelector)}). */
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
    public TaskSelector withAfterTaskId(long taskId) {
        return new TaskSelector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
            completedAfter, completedBefore, errorContains, errorSignature, outcome, taskId, beforeTaskId, headers, limit);
    }

    /** This selector with a new {@link #beforeTaskId()} cursor. */
    public TaskSelector withBeforeTaskId(long taskId) {
        return new TaskSelector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
            completedAfter, completedBefore, errorContains, errorSignature, outcome, afterTaskId, taskId, headers, limit);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof TaskSelector other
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
        return "TaskSelector["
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
            + ", headers=" + Checks.names(headers)
            + ", limit=" + limit
            + ']';
    }

    /** Builder for {@link TaskSelector}; {@link #limit(int)} is required. */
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

        /** Maximum rows one call touches, {@code 1..}{@value TaskSelector#MAX_LIMIT}. */
        public Builder limit(int limit) {
            this.limit = limit;
            return this;
        }

        public TaskSelector build() {
            return new TaskSelector(topic, identifier, state, createdAfter, createdBefore, deadAfter, deadBefore,
                completedAfter, completedBefore, errorContains, errorSignature, outcome, afterTaskId, beforeTaskId,
                headers, limit);
        }
    }
}
