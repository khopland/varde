package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import io.github.khopland.varde.steps.Pipeline;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable handle for a payload-less topic where only the task identifier (e.g.
 * {@code partsnummer} or reference key) matters, avoiding {@code Void}/{@code null} noise.
 *
 * <p>Obtained via {@link Varde#keyTopic(String)} without requiring a handler up front. Like
 * {@link Topic}, push methods automatically stage downstream tasks when called inside an active
 * {@link TopicScope} and execute directly via {@link Varde} outside one.
 */
public final class KeyTopic {

    private final Varde varde;
    private final TopicRef<Void> ref;
    private final TopicOptions options;

    KeyTopic(Varde varde, TopicRef<Void> ref, TopicOptions options) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.ref = Objects.requireNonNull(ref, "ref");
        this.options = Objects.requireNonNull(options, "options");
    }

    /** Convenience SAM handler for payload-less tasks that only need the task's identifier. */
    @FunctionalInterface
    public interface KeyHandler {
        Decision handle(String identifier) throws Exception;
    }

    public String name() {
        return ref.name();
    }

    public TopicRef<Void> ref() {
        return ref;
    }

    public TopicOptions options() {
        return options;
    }

    public Varde varde() {
        return varde;
    }

    /** Returns a handle for the same topic configured with {@code options}. */
    public KeyTopic withOptions(TopicOptions options) {
        return new KeyTopic(varde, ref, Objects.requireNonNull(options, "options"));
    }

    /** Returns a handle for the same topic with options customized from this handle's current options. */
    public KeyTopic withOptions(Consumer<TopicOptions.Builder> configurer) {
        Objects.requireNonNull(configurer, "configurer");
        TopicOptions.Builder builder = options.toBuilder();
        configurer.accept(builder);
        return new KeyTopic(varde, ref, builder.build());
    }

    // -----------------------------------------------------------------------
    // Push operations (TopicScope-aware)
    // -----------------------------------------------------------------------

    /** Enqueues a key-only task with {@link Insertion#APPEND}. */
    public @Nullable PushResult push(String identifier) {
        return dispatch(TaskDraft.of(ref, identifier, null));
    }

    /** Enqueues a key-only task with {@link Insertion#REPLACE}. */
    public @Nullable PushResult replace(String identifier) {
        return dispatch(TaskDraft.builder(ref, identifier).replace().build());
    }

    /** Enqueues a key-only task with {@link Insertion#COALESCE}. */
    public @Nullable PushResult coalesce(String identifier) {
        return dispatch(TaskDraft.builder(ref, identifier).coalesce().build());
    }

    /** Enqueues a batch of key-only tasks with {@link Insertion#APPEND}. */
    public @Nullable List<PushResult> pushAll(Collection<String> identifiers) {
        return dispatchAll(toDrafts(ref, identifiers, Insertion.APPEND));
    }

    /** Enqueues a batch of key-only tasks with {@link Insertion#REPLACE}. */
    public @Nullable List<PushResult> replaceAll(Collection<String> identifiers) {
        return dispatchAll(toDrafts(ref, identifiers, Insertion.REPLACE));
    }

    /** Starts a fluent draft builder for this key topic. */
    public DraftBuilder draft(String identifier) {
        return new DraftBuilder(this, TaskDraft.builder(ref, identifier));
    }

    /**
     * Inside an active {@link TopicScope}, stages a key-only task on this topic reusing the current
     * task's {@link Task#identifier()}.
     *
     * @throws IllegalStateException if called outside an active {@link TopicScope}
     */
    public void sameKey() {
        Task<?> current = TopicScope.requireCurrent();
        current.push(TaskDraft.of(ref, current.identifier(), null));
    }

    /** Cancels all waiting, never-claimed tasks for {@code identifier} on this topic. */
    public int cancelPending(String identifier) {
        return varde.cancelPending(ref, identifier);
    }

    // -----------------------------------------------------------------------
    // Explicit connection & task pushers
    // -----------------------------------------------------------------------

    /**
     * Returns a pusher bound explicitly to {@code connection} (caller commits). Never stages on
     * {@link TopicScope}.
     */
    public ConnectionPusher on(Connection connection) {
        return new ConnectionPusher(ref, varde.on(Objects.requireNonNull(connection, "connection")));
    }

    /**
     * Returns a pusher that stages downstream tasks directly on {@code task} without relying on
     * thread-bound {@link TopicScope}.
     */
    public TaskPusher from(Task<?> task) {
        return new TaskPusher(ref, Objects.requireNonNull(task, "task"));
    }

    // -----------------------------------------------------------------------
    // Handler binding
    // -----------------------------------------------------------------------

    /** Mounts a single-task handler on this topic using this handle's {@link #options()}. */
    public VardeBinding handle(TaskHandler<Void> handler) {
        return handle(options, handler);
    }

    /** Mounts a single-task handler on this topic with explicit {@code options}. */
    public VardeBinding handle(TopicOptions options, TaskHandler<Void> handler) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return mount(Varde.TopicRegistration.of(ref, options, handler));
    }

    /** Mounts a key-only handler receiving just {@link Task#identifier()} using this handle's {@link #options()}. */
    public VardeBinding handleKey(KeyHandler handler) {
        return handleKey(options, handler);
    }

    /** Mounts a key-only handler receiving just {@link Task#identifier()} with explicit {@code options}. */
    public VardeBinding handleKey(TopicOptions options, KeyHandler handler) {
        Objects.requireNonNull(handler, "handler");
        return handle(options, task -> handler.handle(task.identifier()));
    }

    /** Mounts a batch handler on this topic using this handle's {@link #options()}. */
    public VardeBinding handleBatch(BatchHandler<Void> handler) {
        return handleBatch(options, handler);
    }

    /** Mounts a batch handler on this topic with explicit {@code options}. */
    public VardeBinding handleBatch(TopicOptions options, BatchHandler<Void> handler) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return mount(Varde.TopicRegistration.batch(ref, options, handler));
    }

    /** Builds and mounts a {@link Pipeline} handler on this topic using this handle's {@link #options()}. */
    public VardeBinding handlePipeline(Consumer<Pipeline.Builder<Void>> configurer) {
        return handlePipeline(options, configurer);
    }

    /** Builds and mounts a {@link Pipeline} handler on this topic with explicit {@code options}. */
    public VardeBinding handlePipeline(TopicOptions options, Consumer<Pipeline.Builder<Void>> configurer) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(configurer, "configurer");
        Pipeline.Builder<Void> builder = Pipeline.builder();
        configurer.accept(builder);
        return handleBatch(options, builder.build());
    }

    /** Mounts a {@link Pipeline.Fragment} handler using this handle's {@link #options()}. */
    public VardeBinding handlePipeline(Pipeline.Fragment<Void> fragment) {
        return handlePipeline(options, fragment);
    }

    /** Mounts a {@link Pipeline.Fragment} handler with explicit {@code options}. */
    public VardeBinding handlePipeline(TopicOptions options, Pipeline.Fragment<Void> fragment) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(fragment, "fragment");
        return mount(Varde.TopicRegistration.pipeline(ref, options, fragment));
    }

    private VardeBinding mount(Varde.TopicRegistration<Void> registration) {
        varde.mountTopic(registration);
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                varde.unmountTopic(ref);
            }
        };
    }

    private @Nullable PushResult dispatch(TaskDraft<Void> draft) {
        Task<?> current = TopicScope.current();
        if (current != null) {
            current.push(draft);
            return null;
        }
        return varde.push(draft);
    }

    private @Nullable List<PushResult> dispatchAll(List<TaskDraft<Void>> drafts) {
        Task<?> current = TopicScope.current();
        if (current != null) {
            if (!drafts.isEmpty()) {
                current.pushAll(drafts);
            }
            return null;
        }
        return varde.pushAll(drafts);
    }

    private static List<TaskDraft<Void>> toDrafts(
        TopicRef<Void> ref,
        Collection<String> identifiers,
        Insertion insertion
    ) {
        Objects.requireNonNull(identifiers, "identifiers");
        if (identifiers.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<Void>> drafts = new ArrayList<>(identifiers.size());
        for (String id : identifiers) {
            drafts.add(TaskDraft.builder(ref, id).insertion(insertion).build());
        }
        return drafts;
    }

    @Override
    public String toString() {
        return "KeyTopic[" + ref.name() + "]";
    }

    // -----------------------------------------------------------------------
    // Fluent DraftBuilder (TopicScope-aware)
    // -----------------------------------------------------------------------

    /** Fluent draft builder bound to a {@link KeyTopic}. */
    public static final class DraftBuilder {
        private final KeyTopic topic;
        private final TaskDraft.Builder<Void> delegate;

        private DraftBuilder(KeyTopic topic, TaskDraft.Builder<Void> delegate) {
            this.topic = topic;
            this.delegate = delegate;
        }

        public DraftBuilder delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public DraftBuilder runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public DraftBuilder priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public DraftBuilder dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public DraftBuilder ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public DraftBuilder header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public DraftBuilder headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public DraftBuilder insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        public TaskDraft<Void> build() {
            return delegate.build();
        }

        public @Nullable PushResult push() {
            return topic.dispatch(delegate.build());
        }

        public @Nullable PushResult replace() {
            return topic.dispatch(delegate.replace().build());
        }

        public @Nullable PushResult coalesce() {
            return topic.dispatch(delegate.coalesce().build());
        }
    }

    // -----------------------------------------------------------------------
    // Explicit JDBC-connection pusher
    // -----------------------------------------------------------------------

    /** KeyTopic-scoped pusher bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionPusher {
        private final TopicRef<Void> ref;
        private final Varde.Pusher pusher;

        private ConnectionPusher(TopicRef<Void> ref, Varde.Pusher pusher) {
            this.ref = ref;
            this.pusher = pusher;
        }

        public PushResult push(String identifier) {
            return pusher.push(TaskDraft.of(ref, identifier, null));
        }

        public PushResult replace(String identifier) {
            return pusher.push(TaskDraft.builder(ref, identifier).replace().build());
        }

        public PushResult coalesce(String identifier) {
            return pusher.push(TaskDraft.builder(ref, identifier).coalesce().build());
        }

        public List<PushResult> pushAll(Collection<String> identifiers) {
            return pusher.pushAll(toDrafts(ref, identifiers, Insertion.APPEND));
        }

        public List<PushResult> replaceAll(Collection<String> identifiers) {
            return pusher.pushAll(toDrafts(ref, identifiers, Insertion.REPLACE));
        }

        public ConnectionDraftBuilder draft(String identifier) {
            return new ConnectionDraftBuilder(pusher, TaskDraft.builder(ref, identifier));
        }

        public int cancelPending(String identifier) {
            return pusher.cancelPending(ref, identifier);
        }

        /** Wakes workers after the caller commits the connection. */
        public void afterCommit() {
            pusher.afterCommit();
        }
    }

    /** Fluent draft builder bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionDraftBuilder {
        private final Varde.Pusher pusher;
        private final TaskDraft.Builder<Void> delegate;

        private ConnectionDraftBuilder(Varde.Pusher pusher, TaskDraft.Builder<Void> delegate) {
            this.pusher = pusher;
            this.delegate = delegate;
        }

        public ConnectionDraftBuilder delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public ConnectionDraftBuilder runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public ConnectionDraftBuilder priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public ConnectionDraftBuilder dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public ConnectionDraftBuilder ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public ConnectionDraftBuilder header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public ConnectionDraftBuilder headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public ConnectionDraftBuilder insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        public TaskDraft<Void> build() {
            return delegate.build();
        }

        public PushResult push() {
            return pusher.push(delegate.build());
        }

        public PushResult replace() {
            return pusher.push(delegate.replace().build());
        }

        public PushResult coalesce() {
            return pusher.push(delegate.coalesce().build());
        }
    }

    // -----------------------------------------------------------------------
    // Explicit task-staged pusher
    // -----------------------------------------------------------------------

    /** KeyTopic-scoped pusher that stages downstream tasks explicitly on a given {@link Task}. */
    public static final class TaskPusher {
        private final TopicRef<Void> ref;
        private final Task<?> task;

        private TaskPusher(TopicRef<Void> ref, Task<?> task) {
            this.ref = ref;
            this.task = task;
        }

        public void push(String identifier) {
            task.push(TaskDraft.of(ref, identifier, null));
        }

        public void replace(String identifier) {
            task.push(TaskDraft.builder(ref, identifier).replace().build());
        }

        public void coalesce(String identifier) {
            task.push(TaskDraft.builder(ref, identifier).coalesce().build());
        }

        public void pushAll(Collection<String> identifiers) {
            List<TaskDraft<Void>> drafts = toDrafts(ref, identifiers, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Collection<String> identifiers) {
            List<TaskDraft<Void>> drafts = toDrafts(ref, identifiers, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        /** Stages a push reusing {@code task.identifier()}. */
        public void sameKey() {
            task.push(TaskDraft.of(ref, task.identifier(), null));
        }

        public TaskDraftBuilder draft(String identifier) {
            return new TaskDraftBuilder(task, TaskDraft.builder(ref, identifier));
        }
    }

    /** Fluent draft builder staged explicitly on a {@link Task}. */
    public static final class TaskDraftBuilder {
        private final Task<?> task;
        private final TaskDraft.Builder<Void> delegate;

        private TaskDraftBuilder(Task<?> task, TaskDraft.Builder<Void> delegate) {
            this.task = task;
            this.delegate = delegate;
        }

        public TaskDraftBuilder delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public TaskDraftBuilder runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public TaskDraftBuilder priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public TaskDraftBuilder dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public TaskDraftBuilder ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public TaskDraftBuilder header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public TaskDraftBuilder headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public TaskDraftBuilder insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        public TaskDraft<Void> build() {
            return delegate.build();
        }

        public void push() {
            task.push(delegate.build());
        }

        public void replace() {
            task.push(delegate.replace().build());
        }

        public void coalesce() {
            task.push(delegate.coalesce().build());
        }
    }
}
