package io.github.khopland.varde;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/** Unified task inspection view across queue, dead letters, and completed outcomes. */
public final class TaskSummary {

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
