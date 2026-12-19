package io.github.khopland.varde;

import java.sql.Connection;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable producer handle bound to a {@link Varde} instance and a typed topic.
 *
 * <p>Obtained via {@link Varde#topic(Class)} for fluent pushing, batching, draft building, explicit
 * JDBC connections ({@link #on(Connection)}), and explicit task staging ({@link #from(Task)}).
 *
 * <p>When called inside an active {@link TopicScope}, push methods automatically stage downstream
 * tasks on the current task so they commit atomically with its outcome and inherit
 * {@code parentId}/{@code rootId} lineage. Outside a task scope, push methods execute directly via
 * {@link Varde}: a single push returns its {@link PushResult}, a staged push {@code null}.
 *
 * @param <T> payload type ({@code Void} for payload-less key topics)
 */
public final class Topic<T> extends TopicPushes<T, @Nullable PushResult, @Nullable List<PushResult>> {

    private final Varde varde;

    Topic(Varde varde, String name, TypeRef<T> payloadType) {
        super(name, payloadType);
        this.varde = Objects.requireNonNull(varde, "varde");
    }

    /** An identifier and payload pair for batch pushes. */
    public record Entry<T>(String identifier, @Nullable T payload) {
        public Entry {
            Objects.requireNonNull(identifier, "identifier");
            if (identifier.isBlank()) {
                throw new IllegalArgumentException("identifier must not be blank");
            }
        }

        public static <T> Entry<T> of(String identifier, @Nullable T payload) {
            return new Entry<>(identifier, payload);
        }
    }

    public String name() {
        return topicName;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
    }

    public Varde varde() {
        return varde;
    }

    /** Starts a fluent draft builder for a payload-less task on this topic. */
    public DraftBuilder<T> draft(String identifier) {
        return draft(identifier, null);
    }

    /** Starts a fluent draft builder for this topic. */
    public DraftBuilder<T> draft(String identifier, @Nullable T payload) {
        return new DraftBuilder<>(this, draftBuilder(identifier, payload));
    }

    /**
     * Inside an active {@link TopicScope}, stages a payload-less task on this topic reusing the
     * current task's {@link Task#identifier()}.
     */
    public void sameKey() {
        sameKey(null);
    }

    /**
     * Inside an active {@link TopicScope}, stages a task on this topic reusing the current task's
     * {@link Task#identifier()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    public void sameKey(@Nullable T payload) {
        Task<?> current = TopicScope.requireCurrentFor(varde);
        current.push(TaskDraft.ofInternal(topicName, payloadType, current.identifier(), payload));
    }

    /** Cancels all waiting, never-claimed tasks for {@code identifier} on this topic. */
    public int cancelPending(String identifier) {
        return varde.cancelPending(topicName, identifier);
    }

    /**
     * Returns a pusher bound explicitly to {@code connection} (caller commits). Never stages on
     * {@link TopicScope}.
     */
    public ConnectionPusher<T> on(Connection connection) {
        return new ConnectionPusher<>(topicName, payloadType, varde.on(Objects.requireNonNull(connection, "connection")));
    }

    /**
     * Returns a pusher that stages downstream tasks directly on {@code task} without relying on
     * thread-bound {@link TopicScope} (useful in {@link BatchTopicHandler}s or thread-hopping
     * contexts such as Kotlin coroutines).
     */
    public TaskPusher<T> from(Task<?> task) {
        return new TaskPusher<>(topicName, payloadType, Objects.requireNonNull(task, "task"));
    }

    @Override
    @Nullable PushResult dispatch(TaskDraft<T> draft) {
        Task<?> current = TopicScope.currentFor(varde);
        if (current != null) {
            current.push(draft);
            return null;
        }
        return varde.push(draft);
    }

    @Override
    @Nullable List<PushResult> dispatchAll(List<TaskDraft<T>> drafts) {
        Task<?> current = TopicScope.currentFor(varde);
        if (current != null) {
            if (!drafts.isEmpty()) {
                current.pushAll(drafts);
            }
            return null;
        }
        return varde.pushAll(drafts);
    }

    @Override
    public String toString() {
        return "Topic[" + topicName + "]";
    }

    /** Fluent draft builder bound to a {@link Topic}: a push returns {@code null} when staged on the current task. */
    public static final class DraftBuilder<T> extends Drafts<T, @Nullable PushResult, DraftBuilder<T>> {
        private final Topic<T> topic;

        private DraftBuilder(Topic<T> topic, TaskDraft.Builder<T> delegate) {
            super(delegate);
            this.topic = topic;
        }

        @Override
        DraftBuilder<T> self() {
            return this;
        }

        @Override
        @Nullable PushResult dispatch(TaskDraft<T> draft) {
            return topic.dispatch(draft);
        }
    }

    /** Topic-scoped pusher bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionPusher<T> extends TopicPushes<T, PushResult, List<PushResult>> {
        private final Varde.Pusher pusher;

        private ConnectionPusher(String name, TypeRef<T> payloadType, Varde.Pusher pusher) {
            super(name, payloadType);
            this.pusher = pusher;
        }

        @Override
        PushResult dispatch(TaskDraft<T> draft) {
            return pusher.push(draft);
        }

        @Override
        List<PushResult> dispatchAll(List<TaskDraft<T>> drafts) {
            return pusher.pushAll(drafts);
        }

        public ConnectionDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public ConnectionDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new ConnectionDraftBuilder<>(pusher, draftBuilder(identifier, payload));
        }

        public int cancelPending(String identifier) {
            return pusher.cancelPending(topicName, identifier);
        }

        /** Wakes workers after the caller commits the connection. */
        public void afterCommit() {
            pusher.afterCommit();
        }
    }

    /** Fluent draft builder bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionDraftBuilder<T> extends Drafts<T, PushResult, ConnectionDraftBuilder<T>> {
        private final Varde.Pusher pusher;

        private ConnectionDraftBuilder(Varde.Pusher pusher, TaskDraft.Builder<T> delegate) {
            super(delegate);
            this.pusher = pusher;
        }

        @Override
        ConnectionDraftBuilder<T> self() {
            return this;
        }

        @Override
        PushResult dispatch(TaskDraft<T> draft) {
            return pusher.push(draft);
        }
    }

    /**
     * Topic-scoped pusher that stages downstream tasks explicitly on a given {@link Task}. Its pushes
     * return nothing: the tasks are written when that task commits.
     */
    public static final class TaskPusher<T> extends TopicPushes<T, @Nullable Void, @Nullable Void> {
        private final Task<?> task;

        private TaskPusher(String name, TypeRef<T> payloadType, Task<?> task) {
            super(name, payloadType);
            this.task = task;
        }

        @Override
        @Nullable Void dispatch(TaskDraft<T> draft) {
            task.push(draft);
            return null;
        }

        @Override
        @Nullable Void dispatchAll(List<TaskDraft<T>> drafts) {
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
            return null;
        }

        /** Stages a payload-less push reusing {@code task.identifier()}. */
        public void sameKey() {
            sameKey(null);
        }

        /** Stages a push reusing {@code task.identifier()}. */
        public void sameKey(@Nullable T payload) {
            task.push(TaskDraft.ofInternal(topicName, payloadType, task.identifier(), payload));
        }

        public TaskDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public TaskDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new TaskDraftBuilder<>(task, draftBuilder(identifier, payload));
        }
    }

    /** Fluent draft builder staged explicitly on a {@link Task}. */
    public static final class TaskDraftBuilder<T> extends Drafts<T, @Nullable Void, TaskDraftBuilder<T>> {
        private final Task<?> task;

        private TaskDraftBuilder(Task<?> task, TaskDraft.Builder<T> delegate) {
            super(delegate);
            this.task = task;
        }

        @Override
        TaskDraftBuilder<T> self() {
            return this;
        }

        @Override
        @Nullable Void dispatch(TaskDraft<T> draft) {
            task.push(draft);
            return null;
        }
    }
}
