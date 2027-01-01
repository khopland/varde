package io.github.khopland.varde;

import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/** A dead letter, with its payload ({@link TopicAdmin#deadLetters}). */
@JsonPropertyOrder({
    "taskId", "topic", "identifier", "claims", "failures", "createdAt", "deadAt", "contentType", "payload",
    "headers", "lastError"
})
public final class DeadLetterTask {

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
