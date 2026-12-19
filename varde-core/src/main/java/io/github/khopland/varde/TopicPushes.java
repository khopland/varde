package io.github.khopland.varde;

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
 * The push methods {@link Topic}, {@link Topic.ConnectionPusher} and {@link Topic.TaskPusher} share. They differ only
 * in where a draft goes and what a push returns.
 *
 * @param <T> payload type
 * @param <R> what one push returns
 * @param <L> what a batch push returns
 */
abstract sealed class TopicPushes<T, R extends @Nullable Object, L extends @Nullable Object>
    permits Topic, Topic.ConnectionPusher, Topic.TaskPusher {

    final String topicName;
    final TypeRef<T> payloadType;

    TopicPushes(String topicName, TypeRef<T> payloadType) {
        this.topicName = Objects.requireNonNull(topicName, "name");
        this.payloadType = Objects.requireNonNull(payloadType, "payloadType");
    }

    /** Pushes or stages one draft. */
    abstract R dispatch(TaskDraft<T> draft);

    /** Pushes or stages drafts, in order. */
    abstract L dispatchAll(List<TaskDraft<T>> drafts);

    /** Enqueues a payload-less task with {@link Insertion#APPEND}. */
    public R push(String identifier) {
        return push(identifier, null);
    }

    /** Enqueues a task with {@link Insertion#APPEND}. */
    public R push(String identifier, @Nullable T payload) {
        return dispatch(TaskDraft.ofInternal(topicName, payloadType, identifier, payload));
    }

    /** Enqueues a payload-less task with {@link Insertion#REPLACE}. */
    public R replace(String identifier) {
        return replace(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#REPLACE}, cancelling any existing non-active tasks
     * ({@code READY}, {@code SCHEDULED}, {@code SUSPENDED}, and {@code dead_letter}) for the same
     * identifier.
     */
    public R replace(String identifier, @Nullable T payload) {
        return dispatch(draftBuilder(identifier, payload).replace().build());
    }

    /** Enqueues a payload-less task with {@link Insertion#SUPERSEDE}. */
    public R supersede(String identifier) {
        return supersede(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#SUPERSEDE}, cancelling any waiting ({@code READY} or
     * {@code SCHEDULED}) tasks for the same identifier while leaving {@code SUSPENDED} and
     * {@code dead_letter} tasks untouched.
     */
    public R supersede(String identifier, @Nullable T payload) {
        return dispatch(draftBuilder(identifier, payload).supersede().build());
    }

    /** Enqueues a payload-less task with {@link Insertion#COALESCE}. */
    public R coalesce(String identifier) {
        return coalesce(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#COALESCE}, merging into an existing never-claimed
     * coalescable task for the same identifier if present.
     */
    public R coalesce(String identifier, @Nullable T payload) {
        return dispatch(draftBuilder(identifier, payload).coalesce().build());
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#APPEND}. */
    public L pushKeys(Collection<String> identifiers) {
        return dispatchAll(keyDrafts(identifiers, Insertion.APPEND));
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#REPLACE}. */
    public L replaceKeys(Collection<String> identifiers) {
        return dispatchAll(keyDrafts(identifiers, Insertion.REPLACE));
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#SUPERSEDE}. */
    public L supersedeKeys(Collection<String> identifiers) {
        return dispatchAll(keyDrafts(identifiers, Insertion.SUPERSEDE));
    }

    /** Enqueues a batch of tasks with {@link Insertion#APPEND}, in input order. */
    public L pushAll(Collection<Topic.Entry<T>> entries) {
        return dispatchAll(drafts(entries, Insertion.APPEND));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#APPEND}. */
    public L pushAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(drafts(payloadsByIdentifier, Insertion.APPEND));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#APPEND}. */
    public L pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(drafts(items, identifierExtractor, Insertion.APPEND));
    }

    /** Enqueues a batch of tasks with {@link Insertion#REPLACE}, in input order. */
    public L replaceAll(Collection<Topic.Entry<T>> entries) {
        return dispatchAll(drafts(entries, Insertion.REPLACE));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#REPLACE}. */
    public L replaceAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(drafts(payloadsByIdentifier, Insertion.REPLACE));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#REPLACE}. */
    public L replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(drafts(items, identifierExtractor, Insertion.REPLACE));
    }

    /** Enqueues a batch of tasks with {@link Insertion#SUPERSEDE}, in input order. */
    public L supersedeAll(Collection<Topic.Entry<T>> entries) {
        return dispatchAll(drafts(entries, Insertion.SUPERSEDE));
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#SUPERSEDE}. */
    public L supersedeAll(Map<String, T> payloadsByIdentifier) {
        return dispatchAll(drafts(payloadsByIdentifier, Insertion.SUPERSEDE));
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#SUPERSEDE}. */
    public L supersedeAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return dispatchAll(drafts(items, identifierExtractor, Insertion.SUPERSEDE));
    }

    final TaskDraft.Builder<T> draftBuilder(String identifier, @Nullable T payload) {
        return TaskDraft.builderInternal(topicName, payloadType, identifier).payload(payload);
    }

    private List<TaskDraft<T>> keyDrafts(Collection<String> identifiers, Insertion insertion) {
        Objects.requireNonNull(identifiers, "identifiers");
        List<TaskDraft<T>> drafts = new ArrayList<>(identifiers.size());
        for (String id : identifiers) {
            drafts.add(TaskDraft.builderInternal(topicName, payloadType, id).insertion(insertion).build());
        }
        return drafts;
    }

    private List<TaskDraft<T>> drafts(Collection<Topic.Entry<T>> entries, Insertion insertion) {
        Objects.requireNonNull(entries, "entries");
        List<TaskDraft<T>> drafts = new ArrayList<>(entries.size());
        for (Topic.Entry<T> entry : entries) {
            Objects.requireNonNull(entry, "entry");
            drafts.add(draftBuilder(entry.identifier(), entry.payload()).insertion(insertion).build());
        }
        return drafts;
    }

    private List<TaskDraft<T>> drafts(Map<String, T> payloadsByIdentifier, Insertion insertion) {
        Objects.requireNonNull(payloadsByIdentifier, "payloadsByIdentifier");
        List<TaskDraft<T>> drafts = new ArrayList<>(payloadsByIdentifier.size());
        for (Map.Entry<String, T> entry : payloadsByIdentifier.entrySet()) {
            drafts.add(draftBuilder(entry.getKey(), entry.getValue()).insertion(insertion).build());
        }
        return drafts;
    }

    private List<TaskDraft<T>> drafts(
        Collection<T> items,
        Function<? super T, String> identifierExtractor,
        Insertion insertion
    ) {
        Objects.requireNonNull(items, "items");
        Objects.requireNonNull(identifierExtractor, "identifierExtractor");
        List<TaskDraft<T>> drafts = new ArrayList<>(items.size());
        for (T item : items) {
            String id = Objects.requireNonNull(identifierExtractor.apply(item), "identifierExtractor returned null");
            drafts.add(draftBuilder(id, item).insertion(insertion).build());
        }
        return drafts;
    }

    /**
     * The fluent draft builder each pusher returns from {@code draft(...)}.
     *
     * @param <T> payload type
     * @param <R> what a push returns
     * @param <SELF> the builder type returned for chaining
     */
    abstract static sealed class Drafts<T, R extends @Nullable Object, SELF extends Drafts<T, R, SELF>>
        permits Topic.DraftBuilder, Topic.ConnectionDraftBuilder, Topic.TaskDraftBuilder {

        private final TaskDraft.Builder<T> delegate;

        Drafts(TaskDraft.Builder<T> delegate) {
            this.delegate = delegate;
        }

        abstract SELF self();

        /** Pushes or stages the finished draft. */
        abstract R dispatch(TaskDraft<T> draft);

        public SELF delay(Duration delay) {
            delegate.delay(delay);
            return self();
        }

        public SELF runAt(Instant runAt) {
            delegate.runAt(runAt);
            return self();
        }

        public SELF priority(int priority) {
            delegate.priority(priority);
            return self();
        }

        public SELF dedupKey(@Nullable String dedupKey) {
            delegate.dedupKey(dedupKey);
            return self();
        }

        public SELF ttl(Duration ttl) {
            delegate.ttl(ttl);
            return self();
        }

        public SELF header(String key, String value) {
            delegate.header(key, value);
            return self();
        }

        public SELF headers(Map<String, String> headers) {
            delegate.headers(headers);
            return self();
        }

        public SELF insertion(Insertion insertion) {
            delegate.insertion(insertion);
            return self();
        }

        public SELF suspended() {
            delegate.suspended();
            return self();
        }

        public SELF suspended(@Nullable String reason) {
            delegate.suspended(reason);
            return self();
        }

        public TaskDraft<T> build() {
            return delegate.build();
        }

        public R push() {
            return dispatch(delegate.build());
        }

        public R replace() {
            return dispatch(delegate.replace().build());
        }

        public R supersede() {
            return dispatch(delegate.supersede().build());
        }

        public R coalesce() {
            return dispatch(delegate.coalesce().build());
        }
    }
}
