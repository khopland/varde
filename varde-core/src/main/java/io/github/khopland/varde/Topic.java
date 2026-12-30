package io.github.khopland.varde;

import java.sql.Connection;
import java.util.List;
import java.util.Objects;
import java.util.function.BinaryOperator;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable producer handle bound to a {@link Varde} instance and a typed topic.
 *
 * <p>Obtained via {@link Varde#topic(TopicRef)} for fluent pushing, batching, draft building, explicit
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
            Checks.notBlank(identifier, "identifier");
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
     * thread-bound {@link TopicScope} (useful in {@link BatchTopicHandler}s or in code that
     * hops between threads).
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

    /**
     * A task with more options, from {@link Varde#draft(TopicRef, String)}, {@link Topic#draft(String)},
     * {@link Varde.Pusher#draft(TopicRef, String)}, {@link ConnectionPusher} or {@link TaskPusher}.
     *
     * @param <T> payload type
     * @param <R> what a push returns
     */
    public static final class DraftBuilder<T, R extends @Nullable Object> extends DraftOptions<T, DraftBuilder<T, R>> {
        private final TopicPushes<T, R, ?> topic;

        DraftBuilder(TopicPushes<T, R, ?> topic, String identifier) {
            super(topic.topicName, topic.payloadType, identifier);
            this.topic = topic;
        }

        public R push() {
            return topic.dispatch(build());
        }

        public R replace() {
            return insertion(Insertion.REPLACE).push();
        }

        public R coalesce() {
            this.coalesceMerge = null;
            return insertion(Insertion.COALESCE).push();
        }

        /**
         * Enqueues with {@link Insertion#COALESCE}, invoking {@code merge} with {@code (existing, incoming)}
         * when a never-claimed coalescable task for the same identifier is already waiting.
         */
        public R coalesce(BinaryOperator<@Nullable T> merge) {
            this.coalesceMerge = Objects.requireNonNull(merge, "merge");
            return insertion(Insertion.COALESCE).push();
        }
    }

    /** Topic-scoped pusher bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionPusher<T> extends TopicPushes<T, PushResult, List<PushResult>> {
        private final Varde.Pusher pusher;

        ConnectionPusher(String name, TypeRef<T> payloadType, Varde.Pusher pusher) {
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

        public int cancelPending(String identifier) {
            return pusher.cancelPending(topicName, identifier);
        }

        /** Wakes workers after the caller commits the connection. */
        public void afterCommit() {
            pusher.afterCommit();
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
    }
}
