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
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/**
 * Lightweight executable handle bound to a {@link Varde} instance and a typed topic.
 *
 * <p>Obtained via {@link Varde#topic(String, Class)} or {@link Varde#keyTopic(String)} without
 * requiring a handler up front, which allows producers (such as repositories or controllers) to
 * inject a {@code Topic<T>} while handlers are mounted separately via {@link #handle(TaskHandler)},
 * {@link #handleKey(KeyHandler)}, or {@link #handleBatch(BatchHandler)}.
 *
 * <p>When called inside an active {@link TopicScope}, push methods automatically stage downstream
 * tasks on the current task so they commit atomically with its outcome and inherit
 * {@code parentId}/{@code rootId} lineage. Outside a task scope, push methods execute directly via
 * {@link Varde}.
 *
 * @param <T> payload type ({@code Void} for payload-less key topics)
 */
public final class Topic<T> {

    private final Varde varde;
    private final TopicRef<T> ref;
    private final TopicOptions options;

    Topic(Varde varde, TopicRef<T> ref, TopicOptions options) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.ref = Objects.requireNonNull(ref, "ref");
        this.options = Objects.requireNonNull(options, "options");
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
        return ref.name();
    }

    public TypeRef<T> payloadType() {
        return ref.payloadType();
    }

    public TopicRef<T> ref() {
        return ref;
    }

    public TopicOptions options() {
        return options;
    }

    public Varde varde() {
        return varde;
    }

    /** Returns a handle for the same topic configured with {@code options}. */
    public Topic<T> withOptions(TopicOptions options) {
        return new Topic<>(varde, ref, Objects.requireNonNull(options, "options"));
    }

    /** Returns a handle for the same topic with options customized from this handle's current options. */
    public Topic<T> withOptions(Consumer<TopicOptions.Builder> configurer) {
        Objects.requireNonNull(configurer, "configurer");
        TopicOptions.Builder builder = options.toBuilder();
        configurer.accept(builder);
        return new Topic<>(varde, ref, builder.build());
    }

    // -----------------------------------------------------------------------
    // Push operations (TopicScope-aware)
    // -----------------------------------------------------------------------

    /** Enqueues a payload-less task with {@link Insertion#APPEND}. */
    public @Nullable PushResult push(String identifier) {
        return push(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#APPEND}.
     *
     * @return the {@link PushResult} for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable PushResult push(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.of(ref, identifier, payload));
    }

    /** Enqueues a payload-less task with {@link Insertion#REPLACE}. */
    public @Nullable PushResult replace(String identifier) {
        return replace(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#REPLACE}, superseding any waiting tasks for the same
     * identifier.
     *
     * @return the {@link PushResult} for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable PushResult replace(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.builder(ref, identifier).payload(payload).replace().build());
    }

    /** Enqueues a payload-less task with {@link Insertion#COALESCE}. */
    public @Nullable PushResult coalesce(String identifier) {
        return coalesce(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#COALESCE}, merging into an existing never-claimed
     * coalescable task for the same identifier if present.
     *
     * @return the {@link PushResult} for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable PushResult coalesce(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.builder(ref, identifier).payload(payload).coalesce().build());
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#APPEND}. */
    public @Nullable List<PushResult> pushKeys(Collection<String> identifiers) {
        return dispatchAll(toKeyDrafts(ref, identifiers, Insertion.APPEND));
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#REPLACE}. */
    public @Nullable List<PushResult> replaceKeys(Collection<String> identifiers) {
        return dispatchAll(toKeyDrafts(ref, identifiers, Insertion.REPLACE));
    }

    /**
     * Enqueues a batch of tasks with {@link Insertion#APPEND}.
     *
     * @return results in input order for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable List<PushResult> pushAll(Collection<Entry<T>> entries) {
        return dispatchAll(toDrafts(entries, Insertion.APPEND));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#APPEND}. */
    public @Nullable List<PushResult> pushAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(toDrafts(payloadsByIdentifier, Insertion.APPEND));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#APPEND}. */
    public @Nullable List<PushResult> pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(toDrafts(items, identifierExtractor, Insertion.APPEND));
    }

    /**
     * Enqueues a batch of tasks with {@link Insertion#REPLACE}.
     *
     * @return results in input order for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable List<PushResult> replaceAll(Collection<Entry<T>> entries) {
        return dispatchAll(toDrafts(entries, Insertion.REPLACE));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#REPLACE}. */
    public @Nullable List<PushResult> replaceAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(toDrafts(payloadsByIdentifier, Insertion.REPLACE));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#REPLACE}. */
    public @Nullable List<PushResult> replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(toDrafts(items, identifierExtractor, Insertion.REPLACE));
    }

    /** Starts a fluent draft builder for a payload-less task on this topic. */
    public DraftBuilder<T> draft(String identifier) {
        return draft(identifier, null);
    }

    /** Starts a fluent draft builder for this topic. */
    public DraftBuilder<T> draft(String identifier, @Nullable T payload) {
        return new DraftBuilder<>(this, TaskDraft.builder(ref, identifier).payload(payload));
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
        Task<?> current = TopicScope.requireCurrent();
        current.push(TaskDraft.of(ref, current.identifier(), payload));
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
    public ConnectionPusher<T> on(Connection connection) {
        return new ConnectionPusher<>(ref, varde.on(Objects.requireNonNull(connection, "connection")));
    }

    /**
     * Returns a pusher that stages downstream tasks directly on {@code task} without relying on
     * thread-bound {@link TopicScope} (useful in {@link BatchHandler}s or thread-hopping contexts
     * such as Kotlin coroutines).
     */
    public TaskPusher<T> from(Task<?> task) {
        return new TaskPusher<>(ref, Objects.requireNonNull(task, "task"));
    }

    // -----------------------------------------------------------------------
    // Handler binding (separated from handle creation)
    // -----------------------------------------------------------------------

    /** Mounts a single-task handler on this topic using this handle's {@link #options()}. */
    public VardeBinding handle(TaskHandler<T> handler) {
        return handle(options, handler);
    }

    /** Mounts a single-task handler on this topic with explicit {@code options}. */
    public VardeBinding handle(TopicOptions options, TaskHandler<T> handler) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return mount(Varde.TopicRegistration.of(ref, options, handler));
    }

    /** Key-only single-task handler receiving just the task identifier. */
    @FunctionalInterface
    public interface KeyHandler {
        Decision handle(String identifier) throws Exception;
    }

    /** Mounts a key-only single-task handler using this handle's {@link #options()}. */
    public VardeBinding handleKey(KeyHandler handler) {
        return handleKey(options, handler);
    }

    /** Mounts a key-only single-task handler with explicit {@code options}. */
    public VardeBinding handleKey(TopicOptions options, KeyHandler handler) {
        Objects.requireNonNull(handler, "handler");
        return handle(options, task -> handler.handle(task.identifier()));
    }

    /** Mounts a batch handler on this topic using this handle's {@link #options()}. */
    public VardeBinding handleBatch(BatchHandler<T> handler) {
        return handleBatch(options, handler);
    }

    /** Mounts a batch handler on this topic with explicit {@code options}. */
    public VardeBinding handleBatch(TopicOptions options, BatchHandler<T> handler) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        return mount(Varde.TopicRegistration.batch(ref, options, handler));
    }

    private VardeBinding mount(Varde.TopicRegistration<T> registration) {
        varde.mountTopic(registration);
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                varde.unmountTopic(ref);
            }
        };
    }

    private @Nullable PushResult dispatch(TaskDraft<T> draft) {
        Task<?> current = TopicScope.current();
        if (current != null) {
            current.push(draft);
            return null;
        }
        return varde.push(draft);
    }

    private @Nullable List<PushResult> dispatchAll(List<TaskDraft<T>> drafts) {
        Task<?> current = TopicScope.current();
        if (current != null) {
            if (!drafts.isEmpty()) {
                current.pushAll(drafts);
            }
            return null;
        }
        return varde.pushAll(drafts);
    }

    private List<TaskDraft<T>> toDrafts(Collection<Entry<T>> entries, Insertion insertion) {
        return toDrafts(ref, entries, insertion);
    }

    private List<TaskDraft<T>> toDrafts(Map<String, T> payloadsByIdentifier, Insertion insertion) {
        return toDrafts(ref, payloadsByIdentifier, insertion);
    }

    private List<TaskDraft<T>> toDrafts(
        Collection<T> items,
        Function<? super T, String> identifierExtractor,
        Insertion insertion
    ) {
        return toDrafts(ref, items, identifierExtractor, insertion);
    }

    private static <T> List<TaskDraft<T>> toKeyDrafts(
        TopicRef<T> ref,
        Collection<String> identifiers,
        Insertion insertion
    ) {
        Objects.requireNonNull(identifiers, "identifiers");
        if (identifiers.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(identifiers.size());
        for (String id : identifiers) {
            drafts.add(TaskDraft.builder(ref, id).insertion(insertion).build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        TopicRef<T> ref,
        Collection<Entry<T>> entries,
        Insertion insertion
    ) {
        Objects.requireNonNull(entries, "entries");
        if (entries.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(entries.size());
        for (Entry<T> entry : entries) {
            Objects.requireNonNull(entry, "entry");
            drafts.add(TaskDraft.builder(ref, entry.identifier())
                .payload(entry.payload())
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        TopicRef<T> ref,
        Map<String, T> payloadsByIdentifier,
        Insertion insertion
    ) {
        Objects.requireNonNull(payloadsByIdentifier, "payloadsByIdentifier");
        if (payloadsByIdentifier.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(payloadsByIdentifier.size());
        for (Map.Entry<String, T> entry : payloadsByIdentifier.entrySet()) {
            drafts.add(TaskDraft.builder(ref, entry.getKey())
                .payload(entry.getValue())
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        TopicRef<T> ref,
        Collection<T> items,
        Function<? super T, String> identifierExtractor,
        Insertion insertion
    ) {
        Objects.requireNonNull(items, "items");
        Objects.requireNonNull(identifierExtractor, "identifierExtractor");
        if (items.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(items.size());
        for (T item : items) {
            String id = Objects.requireNonNull(identifierExtractor.apply(item), "identifierExtractor returned null");
            drafts.add(TaskDraft.builder(ref, id)
                .payload(item)
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    @Override
    public String toString() {
        return "Topic[" + ref.name() + "]";
    }

    // -----------------------------------------------------------------------
    // Fluent DraftBuilder (TopicScope-aware)
    // -----------------------------------------------------------------------

    /** Fluent draft builder bound to a {@link Topic}. */
    public static final class DraftBuilder<T> {
        private final Topic<T> topic;
        private final TaskDraft.Builder<T> delegate;

        private DraftBuilder(Topic<T> topic, TaskDraft.Builder<T> delegate) {
            this.topic = topic;
            this.delegate = delegate;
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

        public TaskDraft<T> build() {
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

    /** Topic-scoped pusher bound to an explicit JDBC {@link Connection}. */
    public static final class ConnectionPusher<T> {
        private final TopicRef<T> ref;
        private final Varde.Pusher pusher;

        private ConnectionPusher(TopicRef<T> ref, Varde.Pusher pusher) {
            this.ref = ref;
            this.pusher = pusher;
        }

        public PushResult push(String identifier) {
            return push(identifier, null);
        }

        public PushResult push(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.of(ref, identifier, payload));
        }

        public PushResult replace(String identifier) {
            return replace(identifier, null);
        }

        public PushResult replace(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.builder(ref, identifier).payload(payload).replace().build());
        }

        public PushResult coalesce(String identifier) {
            return coalesce(identifier, null);
        }

        public PushResult coalesce(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.builder(ref, identifier).payload(payload).coalesce().build());
        }

        public List<PushResult> pushKeys(Collection<String> identifiers) {
            return pusher.pushAll(toKeyDrafts(ref, identifiers, Insertion.APPEND));
        }

        public List<PushResult> replaceKeys(Collection<String> identifiers) {
            return pusher.pushAll(toKeyDrafts(ref, identifiers, Insertion.REPLACE));
        }

        public List<PushResult> pushAll(Collection<Entry<T>> entries) {
            return pusher.pushAll(toDrafts(ref, entries, Insertion.APPEND));
        }

        public List<PushResult> pushAll(Map<String, T> payloadsByIdentifier) {
            return pusher.pushAll(toDrafts(ref, payloadsByIdentifier, Insertion.APPEND));
        }

        public List<PushResult> pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            return pusher.pushAll(toDrafts(ref, items, identifierExtractor, Insertion.APPEND));
        }

        public List<PushResult> replaceAll(Collection<Entry<T>> entries) {
            return pusher.pushAll(toDrafts(ref, entries, Insertion.REPLACE));
        }

        public List<PushResult> replaceAll(Map<String, T> payloadsByIdentifier) {
            return pusher.pushAll(toDrafts(ref, payloadsByIdentifier, Insertion.REPLACE));
        }

        public List<PushResult> replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            return pusher.pushAll(toDrafts(ref, items, identifierExtractor, Insertion.REPLACE));
        }

        public ConnectionDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public ConnectionDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new ConnectionDraftBuilder<>(pusher, TaskDraft.builder(ref, identifier).payload(payload));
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
    public static final class ConnectionDraftBuilder<T> {
        private final Varde.Pusher pusher;
        private final TaskDraft.Builder<T> delegate;

        private ConnectionDraftBuilder(Varde.Pusher pusher, TaskDraft.Builder<T> delegate) {
            this.pusher = pusher;
            this.delegate = delegate;
        }

        public ConnectionDraftBuilder<T> delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public ConnectionDraftBuilder<T> runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public ConnectionDraftBuilder<T> priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public ConnectionDraftBuilder<T> dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public ConnectionDraftBuilder<T> ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public ConnectionDraftBuilder<T> header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public ConnectionDraftBuilder<T> headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public ConnectionDraftBuilder<T> insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        public TaskDraft<T> build() {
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
    // Explicit task-staged pusher (escape hatch for thread-hopping contexts)
    // -----------------------------------------------------------------------

    /** Topic-scoped pusher that stages downstream tasks explicitly on a given {@link Task}. */
    public static final class TaskPusher<T> {
        private final TopicRef<T> ref;
        private final Task<?> task;

        private TaskPusher(TopicRef<T> ref, Task<?> task) {
            this.ref = ref;
            this.task = task;
        }

        public void push(String identifier) {
            push(identifier, null);
        }

        public void push(String identifier, @Nullable T payload) {
            task.push(TaskDraft.of(ref, identifier, payload));
        }

        public void replace(String identifier) {
            replace(identifier, null);
        }

        public void replace(String identifier, @Nullable T payload) {
            task.push(TaskDraft.builder(ref, identifier).payload(payload).replace().build());
        }

        public void coalesce(String identifier) {
            coalesce(identifier, null);
        }

        public void coalesce(String identifier, @Nullable T payload) {
            task.push(TaskDraft.builder(ref, identifier).payload(payload).coalesce().build());
        }

        public void pushKeys(Collection<String> identifiers) {
            List<TaskDraft<T>> drafts = toKeyDrafts(ref, identifiers, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceKeys(Collection<String> identifiers) {
            List<TaskDraft<T>> drafts = toKeyDrafts(ref, identifiers, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Collection<Entry<T>> entries) {
            List<TaskDraft<T>> drafts = toDrafts(ref, entries, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Map<String, T> payloadsByIdentifier) {
            List<TaskDraft<T>> drafts = toDrafts(ref, payloadsByIdentifier, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            List<TaskDraft<T>> drafts = toDrafts(ref, items, identifierExtractor, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Collection<Entry<T>> entries) {
            List<TaskDraft<T>> drafts = toDrafts(ref, entries, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Map<String, T> payloadsByIdentifier) {
            List<TaskDraft<T>> drafts = toDrafts(ref, payloadsByIdentifier, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            List<TaskDraft<T>> drafts = toDrafts(ref, items, identifierExtractor, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        /** Stages a payload-less push reusing {@code task.identifier()}. */
        public void sameKey() {
            sameKey(null);
        }

        /** Stages a push reusing {@code task.identifier()}. */
        public void sameKey(@Nullable T payload) {
            task.push(TaskDraft.of(ref, task.identifier(), payload));
        }

        public TaskDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public TaskDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new TaskDraftBuilder<>(task, TaskDraft.builder(ref, identifier).payload(payload));
        }
    }

    /** Fluent draft builder staged explicitly on a {@link Task}. */
    public static final class TaskDraftBuilder<T> {
        private final Task<?> task;
        private final TaskDraft.Builder<T> delegate;

        private TaskDraftBuilder(Task<?> task, TaskDraft.Builder<T> delegate) {
            this.task = task;
            this.delegate = delegate;
        }

        public TaskDraftBuilder<T> delay(Duration delay) {
            delegate.delay(delay);
            return this;
        }

        public TaskDraftBuilder<T> runAt(Instant runAt) {
            delegate.runAt(runAt);
            return this;
        }

        public TaskDraftBuilder<T> priority(int priority) {
            delegate.priority(priority);
            return this;
        }

        public TaskDraftBuilder<T> dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return this;
        }

        public TaskDraftBuilder<T> ttl(Duration ttl) {
            delegate.ttl(ttl);
            return this;
        }

        public TaskDraftBuilder<T> header(String key, String value) {
            delegate.header(key, value);
            return this;
        }

        public TaskDraftBuilder<T> headers(Map<String, String> headers) {
            delegate.headers(headers);
            return this;
        }

        public TaskDraftBuilder<T> insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return this;
        }

        public TaskDraft<T> build() {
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
