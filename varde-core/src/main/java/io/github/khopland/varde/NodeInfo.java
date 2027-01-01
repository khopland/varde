package io.github.khopland.varde;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.jspecify.annotations.Nullable;

/**
 * A node that runs tasks, from {@code varde.node}: its lease, whether it is alive, and the topics it runs. Producer-only
 * nodes have no row, so they are not listed.
 */
public final class NodeInfo {

    private final long id;
    private final String name;
    private final Instant startedAt;
    private final Instant heartbeatAt;
    private final Instant expiresAt;
    private final @Nullable Instant stoppedAt;
    private final boolean alive;
    private final List<String> topics;

    NodeInfo(
        long id,
        String name,
        Instant startedAt,
        Instant heartbeatAt,
        Instant expiresAt,
        @Nullable Instant stoppedAt,
        boolean alive,
        List<String> topics
    ) {
        this.id = id;
        this.name = Objects.requireNonNull(name, "name");
        this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
        this.heartbeatAt = Objects.requireNonNull(heartbeatAt, "heartbeatAt");
        this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
        this.stoppedAt = stoppedAt;
        this.alive = alive;
        this.topics = List.copyOf(topics);
    }

    @JsonProperty("id")
    public long id() {
        return id;
    }

    @JsonProperty("name")
    public String name() {
        return name;
    }

    @JsonProperty("startedAt")
    public Instant startedAt() {
        return startedAt;
    }

    @JsonProperty("heartbeatAt")
    public Instant heartbeatAt() {
        return heartbeatAt;
    }

    @JsonProperty("expiresAt")
    public Instant expiresAt() {
        return expiresAt;
    }

    @JsonProperty("stoppedAt")
    public @Nullable Instant stoppedAt() {
        return stoppedAt;
    }

    @JsonProperty("alive")
    public boolean alive() {
        return alive;
    }

    /**
     * The names of the topics it runs, in order: those it has handlers for, less what its
     * {@code includeTopics} and {@code excludeTopics} leave out.
     */
    @JsonProperty("topics")
    public List<String> topics() {
        return topics;
    }

    public static Builder builder(long id, String name, Instant startedAt, Instant heartbeatAt, Instant expiresAt) {
        return new Builder(id, name, startedAt, heartbeatAt, expiresAt);
    }

    public Builder toBuilder() {
        return new Builder(id, name, startedAt, heartbeatAt, expiresAt)
            .stoppedAt(stoppedAt)
            .alive(alive)
            .topics(topics);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof NodeInfo other
            && id == other.id
            && name.equals(other.name)
            && startedAt.equals(other.startedAt)
            && heartbeatAt.equals(other.heartbeatAt)
            && expiresAt.equals(other.expiresAt)
            && Objects.equals(stoppedAt, other.stoppedAt)
            && alive == other.alive
            && topics.equals(other.topics);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, startedAt, heartbeatAt, expiresAt, stoppedAt, alive, topics);
    }

    @Override
    public String toString() {
        return "NodeInfo["
            + "id=" + id
            + ", name=" + name
            + ", startedAt=" + startedAt
            + ", heartbeatAt=" + heartbeatAt
            + ", expiresAt=" + expiresAt
            + ", stoppedAt=" + stoppedAt
            + ", alive=" + alive
            + ", topics=" + topics
            + ']';
    }

    /** Builder for {@link NodeInfo}. */
    public static final class Builder {
        private final long id;
        private final String name;
        private final Instant startedAt;
        private final Instant heartbeatAt;
        private final Instant expiresAt;
        private @Nullable Instant stoppedAt;
        private boolean alive;
        private List<String> topics = List.of();

        private Builder(long id, String name, Instant startedAt, Instant heartbeatAt, Instant expiresAt) {
            this.id = id;
            this.name = Objects.requireNonNull(name, "name");
            this.startedAt = Objects.requireNonNull(startedAt, "startedAt");
            this.heartbeatAt = Objects.requireNonNull(heartbeatAt, "heartbeatAt");
            this.expiresAt = Objects.requireNonNull(expiresAt, "expiresAt");
        }

        public Builder stoppedAt(@Nullable Instant stoppedAt) {
            this.stoppedAt = stoppedAt;
            return this;
        }

        public Builder alive(boolean alive) {
            this.alive = alive;
            return this;
        }

        public Builder topics(List<String> topics) {
            this.topics = Objects.requireNonNull(topics, "topics");
            return this;
        }

        public NodeInfo build() {
            return new NodeInfo(id, name, startedAt, heartbeatAt, expiresAt, stoppedAt, alive, topics);
        }
    }
}
