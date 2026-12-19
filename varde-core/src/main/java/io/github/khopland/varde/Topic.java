package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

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
 * {@link Varde}.
 *
 * @param <T> payload type ({@code Void} for payload-less key topics)
 */
public final class Topic<T> {

    private final Varde varde;
    private final String name;
    private final TypeRef<T> payloadType;

    Topic(Varde varde, String name, TypeRef<T> payloadType) {
        this.varde = Objects.requireNonNull(varde, "varde");
        this.name = Objects.requireNonNull(name, "name");
        this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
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
        return name;
    }

    public TypeRef<T> payloadType() {
        return payloadType;
    }

    public Varde varde() {
        return varde;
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
        return dispatch(TaskDraft.ofInternal(name, payloadType, identifier, payload));
    }

    /** Enqueues a payload-less task with {@link Insertion#REPLACE}. */
    public @Nullable PushResult replace(String identifier) {
        return replace(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#REPLACE}, cancelling any existing non-active tasks
     * ({@code READY}, {@code SCHEDULED}, {@code SUSPENDED}, and {@code dead_letter}) for the same
     * identifier.
     *
     * @return the {@link PushResult} for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable PushResult replace(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).replace().build());
    }

    /** Enqueues a payload-less task with {@link Insertion#SUPERSEDE}. */
    public @Nullable PushResult supersede(String identifier) {
        return supersede(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#SUPERSEDE}, cancelling any waiting ({@code READY} or
     * {@code SCHEDULED}) tasks for the same identifier while leaving {@code SUSPENDED} and
     * {@code dead_letter} tasks untouched.
     *
     * @return the {@link PushResult} for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable PushResult supersede(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).supersede().build());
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
        return dispatch(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).coalesce().build());
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#APPEND}. */
    public @Nullable List<PushResult> pushKeys(Collection<String> identifiers) {
        return dispatchAll(toKeyDrafts(name, payloadType, identifiers, Insertion.APPEND));
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#REPLACE}. */
    public @Nullable List<PushResult> replaceKeys(Collection<String> identifiers) {
        return dispatchAll(toKeyDrafts(name, payloadType, identifiers, Insertion.REPLACE));
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#SUPERSEDE}. */
    public @Nullable List<PushResult> supersedeKeys(Collection<String> identifiers) {
        return dispatchAll(toKeyDrafts(name, payloadType, identifiers, Insertion.SUPERSEDE));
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

    /**
     * Enqueues a batch of tasks with {@link Insertion#SUPERSEDE}.
     *
     * @return results in input order for a direct push, or {@code null} when staged onto the active
     *         {@link TopicScope} task
     */
    public @Nullable List<PushResult> supersedeAll(Collection<Entry<T>> entries) {
        return dispatchAll(toDrafts(entries, Insertion.SUPERSEDE));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#SUPERSEDE}. */
    public @Nullable List<PushResult> supersedeAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(toDrafts(payloadsByIdentifier, Insertion.SUPERSEDE));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#SUPERSEDE}. */
    public @Nullable List<PushResult> supersedeAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(toDrafts(items, identifierExtractor, Insertion.SUPERSEDE));
    }

    /** Starts a fluent draft builder for a payload-less task on this topic. */
    public DraftBuilder<T> draft(String identifier) {
        return draft(identifier, null);
    }

    /** Starts a fluent draft builder for this topic. */
    public DraftBuilder<T> draft(String identifier, @Nullable T payload) {
        return new DraftBuilder<>(this, TaskDraft.builderInternal(name, payloadType, identifier).payload(payload));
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
        current.push(TaskDraft.ofInternal(name, payloadType, current.identifier(), payload));
    }

    /** Cancels all waiting, never-claimed tasks for {@code identifier} on this topic. */
    public int cancelPending(String identifier) {
        return varde.cancelPending(name, identifier);
    }

    // -----------------------------------------------------------------------
    // Explicit connection & task pushers
    // -----------------------------------------------------------------------

    /**
     * Returns a pusher bound explicitly to {@code connection} (caller commits). Never stages on
     * {@link TopicScope}.
     */
    public ConnectionPusher<T> on(Connection connection) {
        return new ConnectionPusher<>(name, payloadType, varde.on(Objects.requireNonNull(connection, "connection")));
    }

    /**
     * Returns a pusher that stages downstream tasks directly on {@code task} without relying on
     * thread-bound {@link TopicScope} (useful in {@link BatchTopicHandler}s or thread-hopping
     * contexts such as Kotlin coroutines).
     */
    public TaskPusher<T> from(Task<?> task) {
        return new TaskPusher<>(name, payloadType, Objects.requireNonNull(task, "task"));
    }

    private @Nullable PushResult dispatch(TaskDraft<T> draft) {
        Task<?> current = TopicScope.currentFor(varde);
        if (current != null) {
            current.push(draft);
            return null;
        }
        return varde.push(draft);
    }

    private @Nullable List<PushResult> dispatchAll(List<TaskDraft<T>> drafts) {
        Task<?> current = TopicScope.currentFor(varde);
        if (current != null) {
            if (!drafts.isEmpty()) {
                current.pushAll(drafts);
            }
            return null;
        }
        return varde.pushAll(drafts);
    }

    private List<TaskDraft<T>> toDrafts(Collection<Entry<T>> entries, Insertion insertion) {
        return toDrafts(name, payloadType, entries, insertion);
    }

    private List<TaskDraft<T>> toDrafts(Map<String, T> payloadsByIdentifier, Insertion insertion) {
        return toDrafts(name, payloadType, payloadsByIdentifier, insertion);
    }

    private List<TaskDraft<T>> toDrafts(
        Collection<T> items,
        Function<? super T, String> identifierExtractor,
        Insertion insertion
    ) {
        return toDrafts(name, payloadType, items, identifierExtractor, insertion);
    }

    private static <T> List<TaskDraft<T>> toKeyDrafts(
        String topicName,
        TypeRef<T> payloadType,
        Collection<String> identifiers,
        Insertion insertion
    ) {
        Objects.requireNonNull(identifiers, "identifiers");
        if (identifiers.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(identifiers.size());
        for (String id : identifiers) {
            drafts.add(TaskDraft.builderInternal(topicName, payloadType, id).insertion(insertion).build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        String topicName,
        TypeRef<T> payloadType,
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
            drafts.add(TaskDraft.builderInternal(topicName, payloadType, entry.identifier())
                .payload(entry.payload())
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        String topicName,
        TypeRef<T> payloadType,
        Map<String, T> payloadsByIdentifier,
        Insertion insertion
    ) {
        Objects.requireNonNull(payloadsByIdentifier, "payloadsByIdentifier");
        if (payloadsByIdentifier.isEmpty()) {
            return List.of();
        }
        List<TaskDraft<T>> drafts = new ArrayList<>(payloadsByIdentifier.size());
        for (Map.Entry<String, T> entry : payloadsByIdentifier.entrySet()) {
            drafts.add(TaskDraft.builderInternal(topicName, payloadType, entry.getKey())
                .payload(entry.getValue())
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    private static <T> List<TaskDraft<T>> toDrafts(
        String topicName,
        TypeRef<T> payloadType,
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
            drafts.add(TaskDraft.builderInternal(topicName, payloadType, id)
                .payload(item)
                .insertion(insertion)
                .build());
        }
        return drafts;
    }

    @Override
    public String toString() {
        return "Topic[" + name + "]";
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

        public DraftBuilder<T> suspended() {
            delegate.suspended();
            return this;
        }

        public DraftBuilder<T> suspended(@Nullable String reason) {
            delegate.suspended(reason);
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

        public @Nullable PushResult supersede() {
            return topic.dispatch(delegate.supersede().build());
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
        private final String name;
        private final TypeRef<T> payloadType;
        private final Varde.Pusher pusher;

        private ConnectionPusher(String name, TypeRef<T> payloadType, Varde.Pusher pusher) {
            this.name = name;
            this.payloadType = payloadType;
            this.pusher = pusher;
        }

        public PushResult push(String identifier) {
            return push(identifier, null);
        }

        public PushResult push(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.ofInternal(name, payloadType, identifier, payload));
        }

        public PushResult replace(String identifier) {
            return replace(identifier, null);
        }

        public PushResult replace(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).replace().build());
        }

        public PushResult supersede(String identifier) {
            return supersede(identifier, null);
        }

        public PushResult supersede(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).supersede().build());
        }

        public PushResult coalesce(String identifier) {
            return coalesce(identifier, null);
        }

        public PushResult coalesce(String identifier, @Nullable T payload) {
            return pusher.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).coalesce().build());
        }

        public List<PushResult> pushKeys(Collection<String> identifiers) {
            return pusher.pushAll(toKeyDrafts(name, payloadType, identifiers, Insertion.APPEND));
        }

        public List<PushResult> replaceKeys(Collection<String> identifiers) {
            return pusher.pushAll(toKeyDrafts(name, payloadType, identifiers, Insertion.REPLACE));
        }

        public List<PushResult> supersedeKeys(Collection<String> identifiers) {
            return pusher.pushAll(toKeyDrafts(name, payloadType, identifiers, Insertion.SUPERSEDE));
        }

        public List<PushResult> pushAll(Collection<Entry<T>> entries) {
            return pusher.pushAll(toDrafts(name, payloadType, entries, Insertion.APPEND));
        }

        public List<PushResult> pushAll(Map<String, T> payloadsByIdentifier) {
            return pusher.pushAll(toDrafts(name, payloadType, payloadsByIdentifier, Insertion.APPEND));
        }

        public List<PushResult> pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            return pusher.pushAll(toDrafts(name, payloadType, items, identifierExtractor, Insertion.APPEND));
        }

        public List<PushResult> replaceAll(Collection<Entry<T>> entries) {
            return pusher.pushAll(toDrafts(name, payloadType, entries, Insertion.REPLACE));
        }

        public List<PushResult> replaceAll(Map<String, T> payloadsByIdentifier) {
            return pusher.pushAll(toDrafts(name, payloadType, payloadsByIdentifier, Insertion.REPLACE));
        }

        public List<PushResult> replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            return pusher.pushAll(toDrafts(name, payloadType, items, identifierExtractor, Insertion.REPLACE));
        }

        public List<PushResult> supersedeAll(Collection<Entry<T>> entries) {
            return pusher.pushAll(toDrafts(name, payloadType, entries, Insertion.SUPERSEDE));
        }

        public List<PushResult> supersedeAll(Map<String, T> payloadsByIdentifier) {
            return pusher.pushAll(toDrafts(name, payloadType, payloadsByIdentifier, Insertion.SUPERSEDE));
        }

        public List<PushResult> supersedeAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            return pusher.pushAll(toDrafts(name, payloadType, items, identifierExtractor, Insertion.SUPERSEDE));
        }

        public ConnectionDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public ConnectionDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new ConnectionDraftBuilder<>(pusher, TaskDraft.builderInternal(name, payloadType, identifier).payload(payload));
        }

        public int cancelPending(String identifier) {
            return pusher.cancelPending(name, identifier);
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

        public ConnectionDraftBuilder<T> suspended() {
            delegate.suspended();
            return this;
        }

        public ConnectionDraftBuilder<T> suspended(@Nullable String reason) {
            delegate.suspended(reason);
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

        public PushResult supersede() {
            return pusher.push(delegate.supersede().build());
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
        private final String name;
        private final TypeRef<T> payloadType;
        private final Task<?> task;

        private TaskPusher(String name, TypeRef<T> payloadType, Task<?> task) {
            this.name = name;
            this.payloadType = payloadType;
            this.task = task;
        }

        public void push(String identifier) {
            push(identifier, null);
        }

        public void push(String identifier, @Nullable T payload) {
            task.push(TaskDraft.ofInternal(name, payloadType, identifier, payload));
        }

        public void replace(String identifier) {
            replace(identifier, null);
        }

        public void replace(String identifier, @Nullable T payload) {
            task.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).replace().build());
        }

        public void supersede(String identifier) {
            supersede(identifier, null);
        }

        public void supersede(String identifier, @Nullable T payload) {
            task.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).supersede().build());
        }

        public void coalesce(String identifier) {
            coalesce(identifier, null);
        }

        public void coalesce(String identifier, @Nullable T payload) {
            task.push(TaskDraft.builderInternal(name, payloadType, identifier).payload(payload).coalesce().build());
        }

        public void pushKeys(Collection<String> identifiers) {
            List<TaskDraft<T>> drafts = toKeyDrafts(name, payloadType, identifiers, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceKeys(Collection<String> identifiers) {
            List<TaskDraft<T>> drafts = toKeyDrafts(name, payloadType, identifiers, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void supersedeKeys(Collection<String> identifiers) {
            List<TaskDraft<T>> drafts = toKeyDrafts(name, payloadType, identifiers, Insertion.SUPERSEDE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Collection<Entry<T>> entries) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, entries, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Map<String, T> payloadsByIdentifier) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, payloadsByIdentifier, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, items, identifierExtractor, Insertion.APPEND);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Collection<Entry<T>> entries) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, entries, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Map<String, T> payloadsByIdentifier) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, payloadsByIdentifier, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, items, identifierExtractor, Insertion.REPLACE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void supersedeAll(Collection<Entry<T>> entries) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, entries, Insertion.SUPERSEDE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void supersedeAll(Map<String, T> payloadsByIdentifier) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, payloadsByIdentifier, Insertion.SUPERSEDE);
            if (!drafts.isEmpty()) {
                task.pushAll(drafts);
            }
        }

        public void supersedeAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
            List<TaskDraft<T>> drafts = toDrafts(name, payloadType, items, identifierExtractor, Insertion.SUPERSEDE);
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
            task.push(TaskDraft.ofInternal(name, payloadType, task.identifier(), payload));
        }

        public TaskDraftBuilder<T> draft(String identifier) {
            return draft(identifier, null);
        }

        public TaskDraftBuilder<T> draft(String identifier, @Nullable T payload) {
            return new TaskDraftBuilder<>(task, TaskDraft.builderInternal(name, payloadType, identifier).payload(payload));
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

        public TaskDraftBuilder<T> suspended() {
            delegate.suspended();
            return this;
        }

        public TaskDraftBuilder<T> suspended(@Nullable String reason) {
            delegate.suspended(reason);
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

        public void supersede() {
            task.push(delegate.supersede().build());
        }

        public void coalesce() {
            task.push(delegate.coalesce().build());
        }
    }
}
