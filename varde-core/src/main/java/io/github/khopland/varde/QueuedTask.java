package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * A ready, scheduled, suspended, or active task in {@code varde.run_queue}. An active one carries its cancel request
 * and the progress it last reported ({@link Task#reportProgress(int, String)}): at once on the node that runs it, a
 * heartbeat later on the others.
 */
public final class QueuedTask {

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
