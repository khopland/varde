package io.github.khopland.varde.feed;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.KeyTopic;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicRef;

import org.jspecify.annotations.Nullable;

/**
 * Fluent sink passed to {@link FeedDispatcher} for emitting downstream Varde tasks from a feed
 * entry. Every task emitted to this sink commits atomically with the feed cursor advance (or
 * before broker acknowledgement for {@link io.github.khopland.varde.feed.source.AckSource} feeds).
 *
 * <p>Works directly with {@link Topic}, {@link KeyTopic}, {@link io.github.khopland.varde.TopicFamily#at(Object)},
 * {@link io.github.khopland.varde.KeyTopicFamily#at(Object)}, and {@link TopicRef}.
 */
public final class FeedSink {

    private final String partition;
    private final List<TaskDraft<?>> drafts;

    FeedSink(String partition, List<TaskDraft<?>> drafts) {
        this.partition = Objects.requireNonNull(partition, "partition");
        this.drafts = Objects.requireNonNull(drafts, "drafts");
    }

    /** Returns the feed partition (or ack lane) currently being polled. */
    public String partition() {
        return partition;
    }

    // -------------------------------------------------------------------------
    // Topic<T> helpers
    // -------------------------------------------------------------------------

    /** Enqueues a task on {@code topic} with {@link Insertion#APPEND}. */
    public <T> void push(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.of(topic.ref(), identifier, payload));
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}. */
    public <T> void replace(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builder(topic.ref(), identifier).payload(payload).replace().build());
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}. */
    public <T> void coalesce(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builder(topic.ref(), identifier).payload(payload).coalesce().build());
    }

    /** Starts a fluent draft targeting {@code topic} with {@code identifier} and {@code payload}. */
    public <T> DraftBuilder<T> draft(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic.ref(), identifier).payload(payload));
    }

    /** Starts a fluent draft targeting {@code topic} with {@code identifier}. */
    public <T> DraftBuilder<T> draft(Topic<T> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic.ref(), identifier));
    }

    // -------------------------------------------------------------------------
    // KeyTopic helpers
    // -------------------------------------------------------------------------

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#APPEND}. */
    public void push(KeyTopic topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.of(topic.ref(), identifier, null));
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    public void replace(KeyTopic topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builder(topic.ref(), identifier).replace().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    public void coalesce(KeyTopic topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        drafts.add(TaskDraft.builder(topic.ref(), identifier).coalesce().build());
    }

    /** Starts a fluent draft targeting a payload-less {@code KeyTopic}. */
    public DraftBuilder<Void> draft(KeyTopic topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic.ref(), identifier));
    }

    // -------------------------------------------------------------------------
    // TopicRef<T> helpers & raw draft escape hatch
    // -------------------------------------------------------------------------

    /** Enqueues a task on {@code topic} with {@link Insertion#APPEND}. */
    public <T> void push(TopicRef<T> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.of(topic, identifier, payload));
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}. */
    public <T> void replace(TopicRef<T> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}. */
    public <T> void coalesce(TopicRef<T> topic, String identifier, @Nullable T payload) {
        drafts.add(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Starts a fluent draft targeting {@code topic}. */
    public <T> DraftBuilder<T> draft(TopicRef<T> topic, String identifier) {
        return new DraftBuilder<>(drafts, TaskDraft.builder(topic, identifier));
    }

    /** Adds an already-built {@link TaskDraft} directly to this sink. */
    public void add(TaskDraft<?> draft) {
        drafts.add(Objects.requireNonNull(draft, "draft"));
    }

    /** Fluent draft builder emitting into the enclosing {@link FeedSink}. */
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
