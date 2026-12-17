package io.github.khopland.varde.feed;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;

import org.jspecify.annotations.Nullable;

/**
 * Execution context passed to {@link FeedHandler#onEntry(Object, FeedContext)} and
 * {@link FeedHandler#onPage(List, FeedContext)}.
 *
 * <p>Provides both the JDBC {@link #connection()} participating in the cursor-advance transaction
 * and typed helpers for emitting downstream Varde tasks. Everything written to {@link #connection()}
 * and every task emitted through this context commits or rolls back atomically with the feed cursor
 * advance (or before broker acknowledgement for {@link io.github.khopland.varde.feed.source.AckSource}
 * feeds).
 */
public final class FeedContext {

    private final String partition;
    private final Connection connection;
    private final List<TaskDraft<?>> drafts;

    FeedContext(String partition, Connection connection, List<TaskDraft<?>> drafts) {
        this.partition = Objects.requireNonNull(partition, "partition");
        this.connection = Objects.requireNonNull(connection, "connection");
        this.drafts = Objects.requireNonNull(drafts, "drafts");
    }

    /** Returns the feed partition (or ack lane) currently being polled. */
    public String partition() {
        return partition;
    }

    /**
     * Returns the JDBC connection participating in the cursor-advance transaction. Do not commit,
     * roll back, or close this connection.
     */
    public Connection connection() {
        return connection;
    }

    // -------------------------------------------------------------------------
    // Typed TopicSpec / KeyTopicSpec helpers
    // -------------------------------------------------------------------------

    /** Enqueues a task on {@code topic} with {@link Insertion#APPEND}. */
    public <T> void push(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.of(topic, identifier, payload));
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#APPEND}. */
    public void push(Class<? extends KeyTopicSpec> topic, String identifier) {
        drafts.add(TaskDraft.of(topic, identifier));
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}. */
    public <T> void replace(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    public void replace(Class<? extends KeyTopicSpec> topic, String identifier) {
        drafts.add(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}. */
    public <T> void coalesce(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    public void coalesce(Class<? extends KeyTopicSpec> topic, String identifier) {
        drafts.add(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /** Starts a fluent draft targeting {@code topic} with {@code identifier} and {@code payload}. */
    public <T> DraftBuilder<T> draft(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic, identifier).payload(payload));
    }

    /** Starts a fluent draft targeting {@code topic} (including {@link KeyTopicSpec}) with {@code identifier}. */
    public <T> DraftBuilder<T> draft(Class<? extends TopicSpec<T>> topic, String identifier) {
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic, identifier));
    }

    // -------------------------------------------------------------------------
    // Bound Topic<T> convenience helpers
    // -------------------------------------------------------------------------

    /** Enqueues a task on {@code topic} with {@link Insertion#APPEND}. */
    public <T> void push(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, payload));
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#APPEND}. */
    public void push(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, null));
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}. */
    public <T> void replace(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).replace().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    public void replace(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).replace().build());
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}. */
    public <T> void coalesce(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).coalesce().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    public void coalesce(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).coalesce().build());
    }

    /** Starts a fluent draft targeting {@code topic} with {@code identifier} and {@code payload}. */
    public <T> DraftBuilder<T> draft(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return new DraftBuilder<>(drafts, TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload));
    }

    /** Starts a fluent draft targeting {@code topic} with {@code identifier}. */
    public <T> DraftBuilder<T> draft(Topic<T> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return new DraftBuilder<>(drafts, TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier));
    }

    // -------------------------------------------------------------------------
    // Raw escape hatch
    // -------------------------------------------------------------------------

    /** Adds an already-built {@link TaskDraft} directly to this context. */
    public void add(TaskDraft<?> draft) {
        drafts.add(Objects.requireNonNull(draft, "draft"));
    }

    /** Fluent draft builder emitting into the enclosing {@link FeedContext}. */
    public static final class DraftBuilder<T> {
        private final List<TaskDraft<?>> drafts;
        private final TaskDraft.Builder<T> delegate;

        private DraftBuilder(List<TaskDraft<?>> drafts, TaskDraft.Builder<T> delegate) {
            this.drafts = drafts;
            this.delegate = delegate;
        }

        public DraftBuilder<T> payload(@Nullable T payload) {
            delegate.payload(payload);
            return this;
        }

        public DraftBuilder<T> delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public DraftBuilder<T> runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public DraftBuilder<T> priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public DraftBuilder<T> dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public DraftBuilder<T> ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public DraftBuilder<T> header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public DraftBuilder<T> headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public DraftBuilder<T> insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        /** Emits the built draft using its configured {@link Insertion} (default {@link Insertion#APPEND}). */
        public void push() {
            drafts.add(delegate.build());
        }

        /** Emits the built draft with {@link Insertion#REPLACE}. */
        public void replace() {
            drafts.add(delegate.replace().build());
        }

        /** Emits the built draft with {@link Insertion#COALESCE}. */
        public void coalesce() {
            drafts.add(delegate.coalesce().build());
        }
    }
}
