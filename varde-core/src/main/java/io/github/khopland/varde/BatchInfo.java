package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/** A batch as it stands now ({@link Batches#get(long)}, {@link BatchAdmin}). */
@JsonPropertyOrder({
    "batchId", "name", "state", "total", "pending", "succeeded", "deadLettered", "cancelled", "filtered", "expired",
    "onCompleteTopic", "onCompleteIdentifier", "createdAt", "sealedAt", "completedAt", "key"
})
public final class BatchInfo {

    private final long batchId;
    private final String name;
    private final State state;
    private final int total;
    private final int pending;
    private final int succeeded;
    private final int deadLettered;
    private final int cancelled;
    private final int filtered;
    private final int expired;
    private final @Nullable String onCompleteTopic;
    private final @Nullable String onCompleteIdentifier;
    private final Instant createdAt;
    private final @Nullable Instant sealedAt;
    private final @Nullable Instant completedAt;
    private final @Nullable String key;

    private BatchInfo(Builder b) {
        this.batchId = b.batchId;
        this.name = b.name;
        this.state = b.state;
        this.total = b.total;
        this.pending = b.pending;
        this.succeeded = b.succeeded;
        this.deadLettered = b.deadLettered;
        this.cancelled = b.cancelled;
        this.filtered = b.filtered;
        this.expired = b.expired;
        this.onCompleteTopic = b.onCompleteTopic;
        this.onCompleteIdentifier = b.onCompleteIdentifier;
        this.createdAt = b.createdAt;
        this.sealedAt = b.sealedAt;
        this.completedAt = b.completedAt;
        this.key = b.key;
    }

    @JsonProperty("batchId")
    public long batchId() {
        return batchId;
    }

    /** The name given to {@link Batches#create(String)}. */
    @JsonProperty("name")
    public String name() {
        return name;
    }

    /** Where the batch is in its life. */
    @JsonProperty("state")
    public State state() {
        return state;
    }

    /** Members added so far. */
    @JsonProperty("total")
    public int total() {
        return total;
    }

    /** Members that have not finished yet. */
    @JsonProperty("pending")
    public int pending() {
        return pending;
    }

    /** Members that succeeded. */
    @JsonProperty("succeeded")
    public int succeeded() {
        return succeeded;
    }

    /** Members that are dead letters. */
    @JsonProperty("deadLettered")
    public int deadLettered() {
        return deadLettered;
    }

    /** Members that were cancelled or replaced. */
    @JsonProperty("cancelled")
    public int cancelled() {
        return cancelled;
    }

    /** Members a handler filtered out. */
    @JsonProperty("filtered")
    public int filtered() {
        return filtered;
    }

    /** Members whose TTL ran out. */
    @JsonProperty("expired")
    public int expired() {
        return expired;
    }

    /** The topic of the {@code onComplete} task, or null if the batch has none or the topic was deleted. */
    @JsonProperty("onCompleteTopic")
    public @Nullable String onCompleteTopic() {
        return onCompleteTopic;
    }

    /** The identifier of the {@code onComplete} task, or null. */
    @JsonProperty("onCompleteIdentifier")
    public @Nullable String onCompleteIdentifier() {
        return onCompleteIdentifier;
    }

    /** When the batch was opened. */
    @JsonProperty("createdAt")
    public Instant createdAt() {
        return createdAt;
    }

    /** When it was sealed, or null. */
    @JsonProperty("sealedAt")
    public @Nullable Instant sealedAt() {
        return sealedAt;
    }

    /** When it completed or was cancelled, or null. */
    @JsonProperty("completedAt")
    public @Nullable Instant completedAt() {
        return completedAt;
    }

    /** The external key given to {@link Batches.Builder#key(String)}, or null. */
    @JsonProperty("key")
    public @Nullable String key() {
        return key;
    }

    /** The counts so far, in the shape the {@code onComplete} task receives. */
    public BatchSummary summary() {
        return new BatchSummary(batchId, name, total, succeeded, deadLettered, cancelled, filtered, expired);
    }

    /** A batch's life: open, sealed, then completed; or cancelled before it completed. */
    public enum State {
        /** Takes new members. */
        OPEN,
        /** Takes no new members except follow-ups of its own; completes once nothing is pending. */
        SEALED,
        /** Every member finished and the {@code onComplete} task was pushed. */
        COMPLETED,
        /** Cancelled: its waiting members were cancelled and it never completes. */
        CANCELLED
    }

    public static Builder builder(long batchId, String name, State state, Instant createdAt) {
        return new Builder(batchId, name, state, createdAt);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof BatchInfo other
            && batchId == other.batchId
            && name.equals(other.name)
            && state == other.state
            && total == other.total
            && pending == other.pending
            && succeeded == other.succeeded
            && deadLettered == other.deadLettered
            && cancelled == other.cancelled
            && filtered == other.filtered
            && expired == other.expired
            && Objects.equals(onCompleteTopic, other.onCompleteTopic)
            && Objects.equals(onCompleteIdentifier, other.onCompleteIdentifier)
            && createdAt.equals(other.createdAt)
            && Objects.equals(sealedAt, other.sealedAt)
            && Objects.equals(completedAt, other.completedAt)
            && Objects.equals(key, other.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(batchId, name, state, total, pending, succeeded, deadLettered, cancelled,
            filtered, expired, onCompleteTopic, onCompleteIdentifier, createdAt, sealedAt, completedAt, key);
    }

    @Override
    public String toString() {
        return "BatchInfo["
            + "batchId=" + batchId
            + ", name=" + name
            + ", state=" + state
            + ", total=" + total
            + ", pending=" + pending
            + ", succeeded=" + succeeded
            + ", deadLettered=" + deadLettered
            + ", cancelled=" + cancelled
            + ", filtered=" + filtered
            + ", expired=" + expired
            + ", onCompleteTopic=" + onCompleteTopic
            + ", onCompleteIdentifier=" + onCompleteIdentifier
            + ", createdAt=" + createdAt
            + ", sealedAt=" + sealedAt
            + ", completedAt=" + completedAt
            + ", key=" + key
            + ']';
    }

    /** Builder for {@link BatchInfo}. */
    public static final class Builder {

        private final long batchId;
        private final String name;
        private final State state;
        private int total;
        private int pending;
        private int succeeded;
        private int deadLettered;
        private int cancelled;
        private int filtered;
        private int expired;
        private @Nullable String onCompleteTopic;
        private @Nullable String onCompleteIdentifier;
        private final Instant createdAt;
        private @Nullable Instant sealedAt;
        private @Nullable Instant completedAt;
        private @Nullable String key;

        private Builder(long batchId, String name, State state, Instant createdAt) {
            this.batchId = batchId;
            this.name = Objects.requireNonNull(name, "name");
            this.state = Objects.requireNonNull(state, "state");
            this.createdAt = Objects.requireNonNull(createdAt, "createdAt");
        }

        public Builder total(int total) {
            this.total = total;
            return this;
        }

        public Builder pending(int pending) {
            this.pending = pending;
            return this;
        }

        public Builder succeeded(int succeeded) {
            this.succeeded = succeeded;
            return this;
        }

        public Builder deadLettered(int deadLettered) {
            this.deadLettered = deadLettered;
            return this;
        }

        public Builder cancelled(int cancelled) {
            this.cancelled = cancelled;
            return this;
        }

        public Builder filtered(int filtered) {
            this.filtered = filtered;
            return this;
        }

        public Builder expired(int expired) {
            this.expired = expired;
            return this;
        }

        public Builder onCompleteTopic(@Nullable String onCompleteTopic) {
            this.onCompleteTopic = onCompleteTopic;
            return this;
        }

        public Builder onCompleteIdentifier(@Nullable String onCompleteIdentifier) {
            this.onCompleteIdentifier = onCompleteIdentifier;
            return this;
        }

        public Builder sealedAt(@Nullable Instant sealedAt) {
            this.sealedAt = sealedAt;
            return this;
        }

        public Builder completedAt(@Nullable Instant completedAt) {
            this.completedAt = completedAt;
            return this;
        }

        public Builder key(@Nullable String key) {
            this.key = key;
            return this;
        }

        public BatchInfo build() {
            return new BatchInfo(this);
        }
    }
}
