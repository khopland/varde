package io.github.khopland.varde;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.jspecify.annotations.Nullable;

/**
 * A claimed task delivered to a handler on a virtual thread (holding no DB connection).
 *
 * @param <T> payload type
 */
public interface Task<T> {

    long id();

    String topic();

    String identifier();

    /** Stable key across retries of this task, suitable for external idempotency headers. */
    default String idempotencyKey() {
        return topic() + ":" + id();
    }

    /** Parent task id when this task was pushed from another task's handler or replayed, or null. */
    @Nullable Long parentId();

    /** Root task id of the lineage chain this task belongs to, or null for a root task. */
    @Nullable Long rootId();

    /**
     * Id of the dead-lettered task this task was revived from ({@link VardeAdmin#reviveDeadLetters} and
     * {@link VardeAdmin#reviveWithPayload} give the revived task a new id), or null if it was not revived.
     * Lets handlers carry per-task state (such as {@code varde-workflow} checkpoints) over to the revived task.
     */
    default @Nullable Long revivedFrom() {
        return null;
    }

    /**
     * The batch this task belongs to ({@link TaskDraft.Builder#batch(long)}), or null. A handler adds follow-ups to
     * the same batch with {@code TaskDraft.builder(...).batch(task.batchId())}; the batch then waits for them too.
     */
    default @Nullable Long batchId() {
        return null;
    }

    /**
     * How the members of a completed batch ended, when this task is that batch's {@code onComplete} task
     * ({@link Batches.Builder#onComplete}); null for any other task.
     */
    default @Nullable BatchSummary batchSummary() {
        return null;
    }

    /** Monotonic claim fencing token; pass to downstream stores or idempotent APIs. */
    int claimToken();

    int failures();

    @Nullable T payload();

    /** Pure user headers (never contains internal engine metadata). */
    Map<String, String> headers();

    Instant createdAt();

    /** True if cancellation has been requested while this task is running. */
    boolean isCancelRequested();

    /**
     * When the current handler execution will be interrupted unless it finishes first
     * (initially claim start + {@link TopicOptions#batchDeadline()}, moved later by {@link #extendDeadline}).
     */
    Instant deadline();

    /**
     * Extends this task's (or batch's) handler deadline to at least {@code atLeast} from now.
     * The deadline only ever moves later; once it has passed, extending has no effect.
     *
     * @return the updated deadline
     */
    Instant extendDeadline(Duration atLeast);

    /**
     * Registers a JDBC callback executed inside the task's completion transaction (only on
     * {@link Decision#success()}). Follow-up work may also be staged via {@link #push} /
     * {@link #pushAll} / {@link #coalesce} from inside the hook (e.g. conditional fan-in triggers);
     * hooks must be idempotent if the completion transaction is retried on a transient SQL error.
     */
    void onCommit(CommitHook hook);

    /**
     * Stages a downstream task to be enqueued atomically inside this task's completion transaction
     * (only when this task finishes with {@link Decision#success()}), automatically threading
     * {@code parentId}/{@code rootId} lineage and waking downstream workers post-commit. May be
     * called either during handler execution or from inside a {@link #onCommit(CommitHook)} hook.
     */
    <C> void push(TaskDraft<C> draft);

    /** Stages a batch of downstream tasks targeting the same topic; see {@link #push(TaskDraft)}. */
    <C> void pushAll(List<TaskDraft<C>> drafts);

    /** Stages a downstream task on {@code topic} with {@link Insertion#APPEND}. */
    default <C> void push(Class<? extends TopicSpec<C>> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.of(topic, identifier, payload));
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#APPEND}. */
    default void push(Class<? extends KeyTopicSpec> topic, String identifier) {
        push(TaskDraft.of(topic, identifier));
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#REPLACE}. */
    default <C> void replace(Class<? extends TopicSpec<C>> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    default void replace(Class<? extends KeyTopicSpec> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#SUPERSEDE}. */
    default <C> void supersede(Class<? extends TopicSpec<C>> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).supersede().build());
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#SUPERSEDE}. */
    default void supersede(Class<? extends KeyTopicSpec> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).supersede().build());
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#COALESCE}. */
    default <C> void coalesce(Class<? extends TopicSpec<C>> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    default void coalesce(Class<? extends KeyTopicSpec> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /** Stages a downstream task on {@code topic} reusing this task's {@link #identifier()}. */
    default <C> void sameKey(Class<? extends TopicSpec<C>> topic, @Nullable C payload) {
        push(TaskDraft.of(topic, identifier(), payload));
    }

    /** Stages a downstream key-only task on {@code topic} reusing this task's {@link #identifier()}. */
    default void sameKey(Class<? extends KeyTopicSpec> topic) {
        push(TaskDraft.of(topic, identifier()));
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#APPEND} (explicit escape hatch for {@link TopicScope}). */
    default <C> void push(Topic<C> topic, String identifier, @Nullable C payload) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).push(identifier, payload);
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#REPLACE}. */
    default <C> void replace(Topic<C> topic, String identifier, @Nullable C payload) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).replace(identifier, payload);
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#SUPERSEDE}. */
    default <C> void supersede(Topic<C> topic, String identifier, @Nullable C payload) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).supersede(identifier, payload);
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#COALESCE}. */
    default <C> void coalesce(Topic<C> topic, String identifier, @Nullable C payload) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).coalesce(identifier, payload);
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#APPEND}. */
    default void push(Topic<Void> topic, String identifier) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).push(identifier);
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    default void replace(Topic<Void> topic, String identifier) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).replace(identifier);
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#SUPERSEDE}. */
    default void supersede(Topic<Void> topic, String identifier) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).supersede(identifier);
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    default void coalesce(Topic<Void> topic, String identifier) {
        java.util.Objects.requireNonNull(topic, "topic").from(this).coalesce(identifier);
    }

    /**
     * Returns the {@link BatchContext} bound to {@code type} for this task's claimed batch.
     *
     * @throws IllegalStateException if no {@link BatchContextRegistration} bound {@code type} for this topic
     */
    default <C> C context(Class<C> type) {
        Objects.requireNonNull(type, "type");
        return findContext(type).orElseThrow(() -> new IllegalStateException(
            "No BatchContext bound for " + type.getName() + " on topic '" + topic() + "'"));
    }

    /**
     * Returns the {@link BatchContext} bound to {@code type} for this task's claimed batch, or
     * empty if none is registered.
     */
    default <C> Optional<C> findContext(Class<C> type) {
        Objects.requireNonNull(type, "type");
        return Optional.empty();
    }

    /**
     * Opens this task's observer scope (trace span, MDC, ...) on the current thread, the same scope
     * the engine opens around a single-task handler. A {@link BatchHandler} that works on its tasks
     * one by one, possibly on threads of its own, can open it around each task's work so logs and
     * spans carry that task's context.
     *
     * <p>Tasks the engine did not claim (test doubles, wrappers) return {@link VardeObserver.Scope#NOOP}.
     * Close the scope on the thread that opened it.
     */
    default VardeObserver.Scope openScope() {
        return VardeObserver.Scope.NOOP;
    }

    /**
     * Opens a scoped observer context for a named step (such as a {@link Pipeline} step) on the
     * current thread. Close the scope on the thread that opened it.
     */
    default VardeObserver.Scope openStepScope(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
        return VardeObserver.Scope.NOOP;
    }

    /**
     * Records the step name that produced this task's non-success outcome (for example a
     * {@link Pipeline} step that filtered, suspended, or failed the task) so attempt error history
     * and {@link TaskEvent.Outcome#step()} identify which step stopped the task.
     */
    default void recordOutcomeStep(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
    }
}
