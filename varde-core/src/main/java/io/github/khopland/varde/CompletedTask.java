package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/** A task that is finished ({@link TopicAdmin#outcomes}). */
@JsonPropertyOrder({
    "taskId", "topic", "identifier", "outcome", "claims", "failures", "createdAt", "completedAt", "lastError",
    "discardReason", "discardedBy"
})
public final class CompletedTask {

    private final long taskId;
    private final String topic;
    private final String identifier;
    private final TaskOutcome outcome;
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
    public TaskOutcome outcome() {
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

    public static Builder builder(
        long taskId, String topic, String identifier, TaskOutcome outcome, Instant createdAt, Instant completedAt
    ) {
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
        private final TaskOutcome outcome;
        private int claims;
        private int failures;
        private final Instant createdAt;
        private final Instant completedAt;
        private @Nullable String lastError;
        private @Nullable String discardReason;
        private @Nullable String discardedBy;

        private Builder(
            long taskId, String topic, String identifier, TaskOutcome outcome, Instant createdAt, Instant completedAt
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
