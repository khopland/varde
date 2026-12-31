package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.jspecify.annotations.Nullable;

/**
 * Something that was done by hand, from {@link VardeAdmin#history()}. A call that changed tasks of several topics gives one
 * for each topic, and a call that changed nothing gives none.
 */
@JsonPropertyOrder({
    "id", "at", "kind", "topic", "batchId", "who", "node", "detail", "tasks", "taskIds", "copyIds"
})
public final class AdminAction {

    /** So many ids at most are in {@link #taskIds}. */
    public static final int MAX_IDS = 100;

    private final long id;
    private final Instant at;
    private final Kind kind;
    private final @Nullable String topic;
    private final @Nullable Long batchId;
    private final @Nullable String who;
    private final String node;
    private final @Nullable String detail;
    private final int tasks;
    private final List<Long> taskIds;
    private final List<Long> copyIds;

    private AdminAction(Builder b) {
        this.id = b.id;
        this.at = b.at;
        this.kind = b.kind;
        this.topic = b.topic;
        this.batchId = b.batchId;
        this.who = b.who;
        this.node = b.node;
        this.detail = b.detail;
        this.tasks = b.tasks;
        this.taskIds = b.taskIds;
        this.copyIds = b.copyIds;
    }

    /** Higher for a later one, to page by. */
    @JsonProperty("id")
    public long id() {
        return id;
    }

    @JsonProperty("at")
    public Instant at() {
        return at;
    }

    @JsonProperty("kind")
    public Kind kind() {
        return kind;
    }

    /** The name of the topic, which may be deleted since. Null for a batch, which can have tasks of several topics. */
    @JsonProperty("topic")
    public @Nullable String topic() {
        return topic;
    }

    /** The batch that was cancelled, or null. */
    @JsonProperty("batchId")
    public @Nullable Long batchId() {
        return batchId;
    }

    /** The name given to {@link VardeAdmin#by}, or with the call itself. Null if there was none. */
    @JsonProperty("who")
    public @Nullable String who() {
        return who;
    }

    /** The node that the call was made on. */
    @JsonProperty("node")
    public String node() {
        return node;
    }

    /** Why, or what was set: the reason, the new time, priority or concurrency, or the name of the batch. */
    @JsonProperty("detail")
    public @Nullable String detail() {
        return detail;
    }

    /** How many tasks it changed. */
    @JsonProperty("tasks")
    public int tasks() {
        return tasks;
    }

    /** The first {@value #MAX_IDS} of those tasks, or only the one that {@link AdminHistory#ofTask} was asked about. */
    @JsonProperty("taskIds")
    public List<Long> taskIds() {
        return taskIds;
    }

    /** After a revive or replay, the task that each of {@link #taskIds} was queued again as. */
    @JsonProperty("copyIds")
    public List<Long> copyIds() {
        return copyIds;
    }

    /** What was done. */
    public enum Kind {
        /** {@link TaskAdmin#cancel()}. */
        CANCEL,
        /** {@link TaskAdmin#runNow()}. */
        RUN_NOW,
        /** {@link TaskAdmin#reschedule(Instant)}. */
        RESCHEDULE,
        /** {@link TaskAdmin#reprioritize(int)}. */
        REPRIORITIZE,
        /** {@link TaskAdmin#suspend(String)}. */
        SUSPEND,
        /** {@link TaskAdmin#resume()}. */
        RESUME,
        /** {@link TaskAdmin#revive()}, or {@link VardeAdmin#reviveWithPayload}. */
        REVIVE,
        /** {@link TaskAdmin#discard(String, String)}. */
        DISCARD,
        /** {@link VardeAdmin#replay(long)}. */
        REPLAY,
        /** {@link TopicAdmin#pushRaw(List)}. */
        PUSH,
        /** {@link BatchAdmin#cancel(long)} or {@link BatchAdmin#cancelByKey(String)}. */
        CANCEL_BATCH,
        /** {@link TopicAdmin#pause(String, String)}. */
        PAUSE_TOPIC,
        /** {@link TopicAdmin#resume()}. */
        RESUME_TOPIC,
        /** {@link TopicAdmin#delete()}. */
        DELETE_TOPIC,
        /** {@link TopicAdmin#setConcurrency(int)} or {@link TopicAdmin#setConcurrency(VardeAdmin.ConcurrencyOverride.Spec)}. */
        SET_CONCURRENCY,
        /** {@link TopicAdmin#clearConcurrency()}. */
        CLEAR_CONCURRENCY,
        /** Something that only a newer version of Varde does. */
        OTHER
    }

    public static Builder builder(long id, Instant at, Kind kind, String node) {
        return new Builder(id, at, kind, node);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof AdminAction other
            && id == other.id
            && at.equals(other.at)
            && kind == other.kind
            && Objects.equals(topic, other.topic)
            && Objects.equals(batchId, other.batchId)
            && Objects.equals(who, other.who)
            && node.equals(other.node)
            && Objects.equals(detail, other.detail)
            && tasks == other.tasks
            && taskIds.equals(other.taskIds)
            && copyIds.equals(other.copyIds);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, at, kind, topic, batchId, who, node, detail, tasks, taskIds, copyIds);
    }

    @Override
    public String toString() {
        return "AdminAction["
            + "id=" + id
            + ", at=" + at
            + ", kind=" + kind
            + ", topic=" + topic
            + ", batchId=" + batchId
            + ", who=" + who
            + ", node=" + node
            + ", detail=" + detail
            + ", tasks=" + tasks
            + ", taskIds=" + taskIds
            + ", copyIds=" + copyIds
            + ']';
    }

    /** Builder for {@link AdminAction}. */
    public static final class Builder {

        private final long id;
        private final Instant at;
        private final Kind kind;
        private @Nullable String topic;
        private @Nullable Long batchId;
        private @Nullable String who;
        private final String node;
        private @Nullable String detail;
        private int tasks;
        private List<Long> taskIds = List.of();
        private List<Long> copyIds = List.of();

        private Builder(long id, Instant at, Kind kind, String node) {
            this.id = id;
            this.at = Objects.requireNonNull(at, "at");
            this.kind = Objects.requireNonNull(kind, "kind");
            this.node = Objects.requireNonNull(node, "node");
        }

        public Builder topic(@Nullable String topic) {
            this.topic = topic;
            return this;
        }

        public Builder batchId(@Nullable Long batchId) {
            this.batchId = batchId;
            return this;
        }

        public Builder who(@Nullable String who) {
            this.who = who;
            return this;
        }

        public Builder detail(@Nullable String detail) {
            this.detail = detail;
            return this;
        }

        public Builder tasks(int tasks) {
            this.tasks = tasks;
            return this;
        }

        public Builder taskIds(List<Long> taskIds) {
            this.taskIds = List.copyOf(taskIds);
            return this;
        }

        public Builder copyIds(List<Long> copyIds) {
            this.copyIds = List.copyOf(copyIds);
            return this;
        }

        public AdminAction build() {
            return new AdminAction(this);
        }
    }
}
