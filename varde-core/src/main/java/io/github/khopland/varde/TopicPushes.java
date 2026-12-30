package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.BinaryOperator;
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

    /** Starts a payload-less task on this topic, to push with more options. */
    public Topic.DraftBuilder<T, R> draft(String identifier) {
        return draft(identifier, null);
    }

    /** Starts a task on this topic, to push with more options. */
    public Topic.DraftBuilder<T, R> draft(String identifier, @Nullable T payload) {
        return new Topic.DraftBuilder<>(this, identifier).payload(payload);
    }

    /** Enqueues a payload-less task with {@link Insertion#APPEND}. */
    public R push(String identifier) {
        return push(identifier, null);
    }

    /** Enqueues a task with {@link Insertion#APPEND}. */
    public R push(String identifier, @Nullable T payload) {
        return draft(identifier, payload).push();
    }

    /** Enqueues a payload-less task with {@link Insertion#REPLACE}. */
    public R replace(String identifier) {
        return replace(identifier, null);
    }

    /**
     * Enqueues a task with {@link Insertion#REPLACE}, cancelling any existing non-active tasks
     * ({@code READY}, {@code SCHEDULED}, {@code SUSPENDED}, and dead letters) for the same
     * identifier. To keep suspended tasks and dead letters, push a draft with
     * {@link Insertion#REPLACE_WAITING} instead.
     */
    public R replace(String identifier, @Nullable T payload) {
        return draft(identifier, payload).replace();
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
        return draft(identifier, payload).coalesce();
    }

    /**
     * Enqueues a task with {@link Insertion#COALESCE}, invoking {@code merge} with {@code (existing, incoming)}
     * when a never-claimed coalescable task for {@code identifier} is already waiting. When no such task is
     * waiting, {@code incoming} is enqueued directly without invoking {@code merge}.
     */
    public R coalesce(String identifier, @Nullable T incoming, BinaryOperator<@Nullable T> merge) {
        return draft(identifier, incoming).coalesce(merge);
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#APPEND}. */
    public L pushKeys(Collection<String> identifiers) {
        return all(identifiers, key -> Topic.Entry.of(key, null), Insertion.APPEND);
    }

    /** Enqueues payload-less tasks for {@code identifiers} with {@link Insertion#REPLACE}. */
    public L replaceKeys(Collection<String> identifiers) {
        return all(identifiers, key -> Topic.Entry.of(key, null), Insertion.REPLACE);
    }

    /** Enqueues a batch of tasks with {@link Insertion#APPEND}, in input order. */
    public L pushAll(Collection<Topic.Entry<T>> entries) {
        return all(entries, entry -> entry, Insertion.APPEND);
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#APPEND}. */
    public L pushAll(Map<String, T> payloadsByIdentifier) {
        return all(payloadsByIdentifier.entrySet(), entry -> Topic.Entry.of(entry.getKey(), entry.getValue()), Insertion.APPEND);
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#APPEND}. */
    public L pushAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return all(items, item -> Topic.Entry.of(identifierExtractor.apply(item), item), Insertion.APPEND);
    }

    /** Enqueues a batch of tasks with {@link Insertion#REPLACE}, in input order. */
    public L replaceAll(Collection<Topic.Entry<T>> entries) {
        return all(entries, entry -> entry, Insertion.REPLACE);
    }

    /** Enqueues a map of {@code identifier -> payload} entries with {@link Insertion#REPLACE}. */
    public L replaceAll(Map<String, T> payloadsByIdentifier) {
        return all(payloadsByIdentifier.entrySet(), entry -> Topic.Entry.of(entry.getKey(), entry.getValue()), Insertion.REPLACE);
    }

    /** Enqueues a collection of payloads using {@code identifierExtractor} with {@link Insertion#REPLACE}. */
    public L replaceAll(Collection<T> items, Function<? super T, String> identifierExtractor) {
        return all(items, item -> Topic.Entry.of(identifierExtractor.apply(item), item), Insertion.REPLACE);
    }

    /** Pushes {@code items} in order. */
    private <E> L all(Collection<E> items, Function<? super E, Topic.Entry<T>> entryOf, Insertion insertion) {
        List<TaskDraft<T>> drafts = new ArrayList<>(items.size());
        for (E item : items) {
            Topic.Entry<T> entry = entryOf.apply(item);
            drafts.add(draft(entry.identifier(), entry.payload()).insertion(insertion).build());
        }
        return dispatchAll(drafts);
    }
}
