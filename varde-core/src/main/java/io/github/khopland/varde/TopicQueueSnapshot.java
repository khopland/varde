package io.github.khopland.varde;

import java.time.Instant;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * What one topic's queue looked like at one moment.
 */
public final class TopicQueueSnapshot {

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
