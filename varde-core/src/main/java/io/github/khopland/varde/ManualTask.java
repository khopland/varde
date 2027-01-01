package io.github.khopland.varde;

import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/** A task for {@link TopicAdmin#pushRaw}: what it carries is up to the caller. */
public final class ManualTask {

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
