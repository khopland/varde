package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * The runtime concurrency and batch-size overrides that {@link TopicAdmin#setConcurrency} has set for a topic.
 * At least one of {@link #perNode()}, {@link #globalMax()}, or {@link #batchSize()} is non-null.
 */
public final class ConcurrencyOverride {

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
