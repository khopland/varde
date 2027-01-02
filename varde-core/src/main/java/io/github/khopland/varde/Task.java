package io.github.khopland.varde;

import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimContext;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BinaryOperator;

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

    /**
     * A key for other systems, such as an {@code Idempotency-Key} header, so that they do the work of this task once. It
     * stays the same when the task is retried and when it is revived from a dead letter. A replayed task gets a new one,
     * and so does one that is revived with another payload.
     *
     * <p>It includes when the task was pushed, because ids start over in a new or restored database.
     */
    default String idempotencyKey() {
        return topic() + ":" + id() + ":" + ChronoUnit.MICROS.between(Instant.EPOCH, createdAt());
    }

    /** Parent task id when this task was pushed from another task's handler or replayed, or null. */
    @Nullable Long parentId();

    /** Root task id of the lineage chain this task belongs to, or null for a root task. */
    @Nullable Long rootId();

    /**
     * Id of the dead-lettered task this task was revived from ({@link TaskAdmin#revive} and
     * {@link VardeAdmin#reviveWithPayload} give the revived task a new id), or null if it was not revived.
     * Lets handlers carry per-task state over to the revived task.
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

    /**
     * The time in its schedule that this task is for, such as 03:00 of a nightly report that ran at 03:07 because nodes were
     * down. It stays the same when the task is retried, revived or replayed. When one task makes up for several times that
     * were missed, it is the first of them, unless they came while the task before was still waiting: then it is the last.
     * For a schedule that was run by hand, it is when that happened. Null for a task that no schedule pushed, or that a
     * version before 0.4 did.
     */
    default @Nullable Instant scheduledFor() {
        return null;
    }

    /** Monotonic claim fencing token; pass to downstream stores or idempotent APIs. */
    int claimToken();

    int failures();

    @Nullable T payload();

    /**
     * Returns this task's payload, or throws if it is null.
     *
     * <p>Handy in {@code @NullMarked}, NullAway, or Kotlin handlers for topics that always carry a
     * payload, avoiding a null check on {@link #payload()}.
     *
     * @throws IllegalStateException if the task has no payload
     */
    default T requirePayload() {
        @Nullable T payload = payload();
        if (payload == null) {
            throw new IllegalStateException("Task " + id() + " on topic '" + topic() + "' has no payload");
        }
        return payload;
    }

    /** Pure user headers (never contains internal engine metadata). */
    Map<String, String> headers();

    /** The header of a key, or empty if the task doesn't have it. */
    default <V> Optional<V> header(HeaderKey<V> key) {
        return Optional.ofNullable(headers().get(Objects.requireNonNull(key, "key").name())).map(key::decode);
    }

    /** @throws IllegalStateException if the task doesn't have the header */
    default <V> V requireHeader(HeaderKey<V> key) {
        return header(key).orElseThrow(() -> new IllegalStateException(
            "Task " + id() + " on topic '" + topic() + "' has no header '" + key.name() + "'"));
    }

    Instant createdAt();

    /** True if cancellation has been requested while this task is running. */
    boolean isCancelRequested();

    /**
     * True once this node is shutting down. The handler then has {@link Varde.Builder#shutdownDrainTimeout} to finish before it is
     * interrupted. One that takes longer can stop between two pieces of work and return {@code Decision.later(Duration.ZERO)}:
     * another node goes on at once, from the {@link #cursor()} if one was saved, and no attempt is used up.
     */
    default boolean isShuttingDown() {
        return false;
    }

    /**
     * How far an earlier attempt came: what it last gave to {@link #saveCursor}, or null if there is none. It is the same
     * during the whole attempt. A revived task has the cursor of its dead letter, unless it got another payload. A replayed one
     * starts from the beginning.
     */
    default @Nullable String cursor() {
        return null;
    }

    /**
     * Saves how far this task has come, so that the next attempt can go on from there: after a failure, a shutdown or a crash.
     *
     * <p>In the same transaction, it runs the hooks given to {@link #onCommit} and pushes the tasks staged with {@link #push} so
     * far. So they are done exactly if the cursor is saved, and stay done however the attempt ends. Those that come later wait
     * for the next call, or for the task's success. If a transaction is open on this thread that {@link TransactionBinding} knows
     * of, it all becomes part of that one, and is only saved when that commits.
     *
     * <p>Each call is a transaction, so save after a chunk of work and not after every row. What another thread stages meanwhile
     * waits for the next one.
     *
     * @param cursor what the handler needs to go on, such as the last id it is done with; best kept short
     * @throws VardeException if nothing was saved, for example because this attempt no longer has the task, or if the connection
     *     broke, so that nobody knows. The handler should let it through. If it goes on all the same after a broken connection, and
     *     hooks or tasks were part of the save, the attempt can save no more, and its success counts as a failure: they might
     *     be done twice. The next attempt starts from what was saved. What a hook throws comes through as it is
     * @throws IllegalStateException inside a commit hook, or after the attempt has ended
     */
    default void saveCursor(String cursor) {
        throw new UnsupportedOperationException("This task can't save a cursor: " + getClass().getName());
    }

    /**
     * Runs {@code action} and saves its result with the task, so that a later attempt gets that result instead of running it
     * again: after a failure, a crash or a revive.
     *
     * {@snippet :
     * String charge = task.once("charge", String.class, () -> payments.charge(order, task.idempotencyKey() + ":charge"));
     * String label = task.once("label", String.class, () -> shipping.label(order, charge));
     * }
     *
     * <p>If the node dies after the action has run and before its result is saved, the action runs again. So give an
     * {@link #idempotencyKey()} with the step's name to what must not happen twice. An action that throws saves nothing.
     *
     * <p>Saving is one more round trip for each step. No connection is held while the action runs. If a transaction is open on
     * this thread that {@link TransactionBinding} knows of, the result is only saved when that commits. Unlike
     * {@link #saveCursor}, this leaves what was staged with {@link #push} and {@link #onCommit} for the task's success. Several
     * threads can run different steps at the same time.
     *
     * <p>This is for the two or three calls of an ordinary task, with small results: 32 steps and 64 KB at most. A replayed task,
     * or one that is revived with another payload, begins without results. Split longer work into follow-up tasks.
     *
     * @param step the name of the step, which no other step of this task may have
     * @param type the type of the result, for which there must be a {@link PayloadCodec}
     * @throws VardeException if the result was not saved, for example because this attempt no longer has the task. The handler
     *     should let it through
     * @throws IllegalStateException inside a commit hook, after the attempt has ended, if the step runs already, or if there are
     *     too many or too large results
     */
    default <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        throw new UnsupportedOperationException("This task can't save the results of steps: " + getClass().getName());
    }

    /**
     * Finishes the task as succeeded in the transaction that is open on this thread, such as that of a {@code @Transactional}
     * method. So the task is done exactly if what the handler wrote there commits, with JPA too:
     *
     * {@snippet :
     * @Transactional
     * void markPaid(Task<OrderPlaced> task, String chargeId) {
     *     orders.getReferenceById(task.payload().orderId()).markPaid(chargeId);
     *     task.complete();
     * }
     * }
     *
     * <p>In the same transaction, it runs the hooks given to {@link #onCommit} and pushes the tasks staged with {@link #push}. Call it
     * last, once the other threads of the handler are done: nothing can be staged or saved after it, and the task's row stays
     * locked until the transaction ends. Then return {@link Decision#success()}.
     *
     * <p>Once the transaction has committed, the task is done, whatever the handler returns or throws. If it rolls back, the task
     * goes on as if this had not been called, and the handler may try again. If it returns {@code success} without that, the
     * attempt has failed, since what it wrote is gone.
     *
     * <p>Without a transaction to join, return {@link Decision#success()} instead, and write with {@link #onCommit}.
     *
     * @throws VardeException if this attempt no longer has the task. The handler should let it through, so that the transaction
     *     rolls back. What a hook throws comes through as it is
     * @throws IllegalStateException if no transaction is open that {@link TransactionBinding} knows of, inside a commit hook, after
     *     the attempt has ended, or on a topic with a {@code ClaimContext}, whose tasks commit together
     */
    default void complete() {
        throw new UnsupportedOperationException("This task can't be completed by its handler: " + getClass().getName());
    }

    /**
     * Whether this signal has come, as of the start of this attempt. Return {@link Decision#waitFor} to wait for it.
     *
     * @throws IllegalArgumentException if the signal is one of another topic
     */
    default <S> Signal<S> signal(SignalRef<S> signal) {
        throw new UnsupportedOperationException("This task can't get signals: " + getClass().getName());
    }

    /** {@link #once(String, TypeRef, ScopedValue.CallableOp)} for a result without type parameters. */
    default <R extends @Nullable Object, X extends Throwable> R once(
        String step, Class<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        return once(step, TypeRef.of(type), action);
    }

    /** {@link #once(String, TypeRef, ScopedValue.CallableOp)} for an action that returns nothing. */
    @SuppressWarnings("NullAway") // the result of an action is always null
    default <X extends Throwable> void once(String step, TopicScope.ScopedAction<X> action) throws X {
        this.<Void, X>once(step, TypeRef.of(Void.class), action);
    }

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
     * Says how far the task has come, for operators: {@link TopicAdmin#activeTasks}, {@code /varde/admin} and
     * the dashboard show it while the task runs. It is cheap enough to call in a loop. It is kept in memory, and the node
     * sends the latest of each task it runs to the database with its next heartbeat, so other nodes see it a heartbeat
     * later and it writes nothing per call. It is gone when the attempt ends.
     *
     * @param percent from 0 to 100
     * @param detail what it does now, or null; cut to 200 characters
     */
    default void reportProgress(int percent, @Nullable String detail) {
        new TaskProgress(percent, detail, Instant.EPOCH); // checks the arguments
    }

    /** What this attempt last said with {@link #reportProgress}, or null. */
    default @Nullable TaskProgress progress() {
        return null;
    }

    /**
     * Registers a JDBC callback executed inside the task's completion transaction (only on
     * {@link Decision#success()}), or in that of the next {@link #saveCursor}. Follow-up work may also be staged via {@link #push} /
     * {@link #pushAll} / {@link #coalesce} from inside the hook (e.g. conditional fan-in triggers);
     * hooks must be idempotent if the completion transaction is retried on a transient SQL error.
     * A hook that throws makes this a failed attempt, as if the handler had thrown.
     *
     * <p>The hook has the MDC, the trace and the headers of {@link TopicScope} from where it was registered.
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
    default <C> void push(TopicRef<C> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.of(topic, identifier, payload));
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#APPEND}. */
    default void push(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.of(topic, identifier));
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#REPLACE}. */
    default <C> void replace(TopicRef<C> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    default void replace(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Stages a downstream task on {@code topic} with {@link Insertion#COALESCE}. */
    default <C> void coalesce(TopicRef<C> topic, String identifier, @Nullable C payload) {
        push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Stages a downstream key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    default void coalesce(TopicRef<Void> topic, String identifier) {
        push(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /**
     * Stages a downstream task on {@code topic} with {@link Insertion#COALESCE}, invoking {@code merge}
     * with {@code (existing, incoming)} inside the completion transaction when a never-claimed coalescable
     * task for {@code identifier} is already waiting.
     */
    default <C> void coalesce(
        TopicRef<C> topic,
        String identifier,
        @Nullable C incoming,
        BinaryOperator<@Nullable C> merge
    ) {
        push(TaskDraft.builder(topic, identifier).payload(incoming).coalesce(merge).build());
    }

    /** Stages a downstream task on {@code topic} reusing this task's {@link #identifier()}. */
    default <C> void sameKey(TopicRef<C> topic, @Nullable C payload) {
        push(TaskDraft.of(topic, identifier(), payload));
    }

    /** Stages a downstream key-only task on {@code topic} reusing this task's {@link #identifier()}. */
    default void sameKey(TopicRef<Void> topic) {
        push(TaskDraft.of(topic, identifier()));
    }

    /**
     * Returns the {@link ClaimContext} bound to {@code type} for this task's claimed batch.
     *
     * @throws IllegalStateException if no {@link ClaimContextRegistration} bound {@code type} for this topic
     */
    default <C> C context(Class<C> type) {
        Objects.requireNonNull(type, "type");
        return findContext(type).orElseThrow(() -> new IllegalStateException(
            "No ClaimContext bound for " + type.getName() + " on topic '" + topic() + "'"));
    }

    /**
     * Returns the {@link ClaimContext} bound to {@code type} for this task's claimed batch, or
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
     * Opens a scoped observer context for a named step (such as a {@code Pipeline} step) on the
     * current thread. Close the scope on the thread that opened it.
     */
    default VardeObserver.Scope openStepScope(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
        return VardeObserver.Scope.NOOP;
    }

    /**
     * Records the step name that produced this task's non-success outcome (for example a
     * {@code Pipeline} step that filtered, suspended, or failed the task) so attempt error history
     * and {@link TaskEvent.Outcome#step()} identify which step stopped the task.
     */
    default void recordOutcomeStep(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
    }
}
