package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/** Topic metadata and cluster-wide pause status. */
public final class TopicInfo {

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
