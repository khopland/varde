package io.github.khopland.varde.flow;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Predicate;

import io.github.khopland.varde.KeyTopicSpec;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Topic;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.flow.FlowFn.ThrowingBiFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingConsumer;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowFn.ThrowingSupplier;

import org.jspecify.annotations.Nullable;

/**
 * The deterministic context of a workflow run, passed to {@link WorkflowHandler#run(Flow, Object)}.
 *
 * <p>Every call on it is an entry in the run's journal ({@code varde.flow_event}), identified by its position
 * ({@code seq} 1, 2, 3, ...). The first time a call completes its result is recorded; when the run is activated
 * again (after a timer, a retry, or on another node) the workflow code runs from the start and every recorded call
 * returns its recorded result without running, until execution reaches the first call without a record.
 *
 * <h2>Rules</h2>
 * <ul>
 *   <li>Make the same calls in the same order on every activation. A call whose kind or name differs from the
 *       journal entry at its position throws {@link NonDeterminismException}: the run becomes
 *       {@link RunStatus#STUCK} and its driver task is dead-lettered with the journal kept.</li>
 *   <li>Put everything that may differ between activations behind the context: other systems in steps
 *       ({@link #use}, {@link #step}, {@link #call}, {@link #transact}), the time in {@link #now()}, random values
 *       in {@link #uuid()} and {@link #randomLong()}, waiting in {@link #sleep} and {@link #await(Class)}.</li>
 *   <li>Call the context from the workflow's thread only, one call at a time: calls cannot be nested inside a
 *       step.</li>
 *   <li>A step runs at least once: if the process dies after the side effect but before the step was recorded, it
 *       runs again. Pass its idempotency key ({@code "<workflow>/<runId>/<seq>"}, handed to {@link #call} and
 *       available as {@link #currentIdempotencyKey()}) to external APIs that deduplicate. {@link #transact} runs
 *       exactly once: its SQL commits together with the journal entry.</li>
 *   <li>Results are stored with the engine's {@link io.github.khopland.varde.PayloadCodecs}: the runtime class of a
 *       result is recorded, and a non-empty {@code Collection}, {@code Map} or {@code Optional} needs a generic
 *       method return type ({@link #use}) or a {@link TypeRef}.</li>
 *   <li>Do not catch {@link Throwable} or {@link Error} around context calls: timers and waits unwind the workflow
 *       code with an {@code Error} to park the run.</li>
 * </ul>
 */
public interface Flow {

    /**
     * The deterministic idempotency key of the step running on this thread, or empty outside a step.
     *
     * <p>Inside a workflow step the key is {@code "<workflow>/<runId>/<seq>"}: the same on every retry of the same
     * step, and different for every step of the run. A parallel branch adds its path and a later generation of the run
     * ({@link #continueAsNew}) its number, as in {@code "<workflow>/<runId>/g1/<seq>"}. Pass it to external APIs that deduplicate requests (payment
     * providers, e-mail services) so a step that ran but whose result was not recorded is not applied twice.
     *
     * <p>Bound with a {@link ScopedValue}, so it is visible to code the step calls on the same thread, and to
     * structured-concurrency subtasks it forks, but not to unrelated threads.
     */
    static Optional<String> currentIdempotencyKey() {
        return FlowScope.currentIdempotencyKey();
    }

    // -------------------------------------------------------------------------
    // Identity
    // -------------------------------------------------------------------------

    UUID runId();

    String workflowName();

    String businessKey();

    /** The {@link WorkflowOptions#version()} the run was started with. */
    int workflowVersion();

    /**
     * Marks a versioned change in workflow code so in-flight runs started before a deploy replay their original branch
     * while new runs take the updated branch.
     *
     * <p>On first execution this records {@code maxSupported} under {@code changeId} and returns it. On replay it
     * returns the recorded version, or throws {@link NonDeterminismException} if the recorded version falls outside
     * {@code [minSupported, maxSupported]}.
     *
     * @throws IllegalArgumentException if {@code changeId} is blank or {@code minSupported > maxSupported}
     */
    int version(String changeId, int minSupported, int maxSupported);

    /**
     * True if cancellation has been requested for this run ({@link VardeFlows#cancel} or {@link RunHandle#cancel}).
     * Runs parked in {@link RunStatus#WAITING} are cancelled automatically when woken; a running workflow can poll
     * this between steps to stop early.
     */
    boolean isCancelRequested();

    /** The reason passed to {@link VardeFlows#cancel(UUID, String)}, if cancellation was requested with one. */
    Optional<String> cancelReason();

    // -------------------------------------------------------------------------
    // Steps
    // -------------------------------------------------------------------------

    /**
     * Wraps {@code service} in a proxy implementing all of its interfaces, whose method calls are steps named
     * {@code "Interface.method"}, stored and replayed with the method's generic return type. {@code void} methods
     * are steps without a result. {@code equals}, {@code hashCode} and {@code toString} are not steps.
     *
     * @throws IllegalArgumentException if {@code service} implements no interface
     */
    <S> S use(S service);

    /** A step named {@code "step"}; see {@link #step(String, ThrowingSupplier)}. */
    <T> T step(ThrowingSupplier<T> action) throws Exception;

    /** Runs {@code action} once per run and returns its result; replays return the recorded result. */
    <T> T step(String name, ThrowingSupplier<T> action) throws Exception;

    /** Like {@link #step(String, ThrowingSupplier)}, storing and replaying the result as {@code type}. */
    <T> T step(String name, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception;

    /** Like {@link #step(String, ThrowingSupplier)} with per-step retry, timeout, and catchable failure options. */
    <T> T step(String name, StepOptions options, ThrowingSupplier<T> action) throws Exception;

    /** Like {@link #step(String, TypeRef, ThrowingSupplier)} with per-step options. */
    <T> T step(String name, StepOptions options, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception;

    /** A step without a result named {@code "run"}. */
    void run(ThrowingRunnable action) throws Exception;

    /** Runs {@code action} once per run; replays skip it. */
    void run(String name, ThrowingRunnable action) throws Exception;

    /** Like {@link #run(String, ThrowingRunnable)} with per-step retry, timeout, and catchable failure options. */
    void run(String name, StepOptions options, ThrowingRunnable action) throws Exception;

    /** A step named {@code "call"}; see {@link #call(String, ThrowingFunction)}. */
    <T> T call(ThrowingFunction<String, T> action) throws Exception;

    /** Like {@link #step(String, ThrowingSupplier)}, passing the step's idempotency key to {@code action}. */
    <T> T call(String name, ThrowingFunction<String, T> action) throws Exception;

    /** Like {@link #call(String, ThrowingFunction)}, storing and replaying the result as {@code type}. */
    <T> T call(String name, TypeRef<T> type, ThrowingFunction<String, T> action) throws Exception;

    /** A step without a result named {@code "call"}. */
    void callVoid(ThrowingConsumer<String> action) throws Exception;

    /** Like {@link #run(String, ThrowingRunnable)}, passing the step's idempotency key to {@code action}. */
    void callVoid(String name, ThrowingConsumer<String> action) throws Exception;

    /** A transaction step named {@code "transact"}; see {@link #transact(String, ThrowingFunction)}. */
    <T> T transact(ThrowingFunction<Connection, T> action) throws Exception;

    /**
     * Runs {@code action} on a connection to Varde's database inside the transaction that records the step, so its
     * SQL commits exactly once, together with the journal entry. If {@code action} throws, the transaction rolls
     * back and nothing is recorded. Do not commit, roll back or close the connection.
     */
    <T> T transact(String name, ThrowingFunction<Connection, T> action) throws Exception;

    /** Like {@link #transact(String, ThrowingFunction)}, storing and replaying the result as {@code type}. */
    <T> T transact(String name, TypeRef<T> type, ThrowingFunction<Connection, T> action) throws Exception;

    /** A transaction step without a result named {@code "transact"}. */
    void transactVoid(ThrowingConsumer<Connection> action) throws Exception;

    /** Like {@link #transact(String, ThrowingFunction)} for a transaction without a result. */
    void transactVoid(String name, ThrowingConsumer<Connection> action) throws Exception;

    // -------------------------------------------------------------------------
    // Deterministic time and randomness
    // -------------------------------------------------------------------------

    /** The engine clock's time when this call was first made; replays return the same instant. */
    Instant now();

    /** A random UUID, the same on every replay. */
    UUID uuid();

    /** A random {@code long}, the same on every replay. */
    long randomLong();

    // -------------------------------------------------------------------------
    // Durable timers
    // -------------------------------------------------------------------------

    /**
     * Parks the run for {@code duration}, measured from the first time this call was made. The activation ends and
     * holds no thread or connection while the run waits; the next activation replays up to here and continues.
     */
    void sleep(Duration duration);

    /** Parks the run until {@code target} on the engine clock; see {@link #sleep(Duration)}. */
    void sleepUntil(Instant target);

    // -------------------------------------------------------------------------
    // Signals and composite waits
    // -------------------------------------------------------------------------

    /**
     * Waits for the next signal of {@code signalType} and returns its payload. Signals queue in the run's inbox
     * ({@code varde.flow_signal}) in the order they arrived, so a signal sent before the run reached this call is
     * received at once. While none is there the run parks, holding no thread or connection, until one arrives.
     */
    <S> @Nullable S await(Class<S> signalType);

    /**
     * Waits up to {@code timeout} (counted from the first time this call was reached) for the next signal of
     * {@code signalType}. Empty when the timeout passed, and also when the signal's payload is {@code null}:
     * use {@link #awaitAny} to tell the two apart.
     */
    <S> Optional<S> await(Class<S> signalType, Duration timeout);

    /**
     * Like {@link #await(Class, Duration)}, taking only a signal whose payload passes {@code filter}; others stay
     * in the inbox for later waits.
     */
    <S> Optional<S> await(Class<S> signalType, Predicate<? super S> filter, Duration timeout);

    /**
     * Waits until the first of {@code waits} happens: a matching signal arrives ({@link WaitResult.Signalled}, taking
     * the oldest matching signal in the inbox) or a timer or deadline passes ({@link WaitResult.TimedOut}).
     *
     * <pre>{@code
     * switch (flow.awaitAny(Wait.signal(Approval.class), Wait.signal(Cancel.class), Wait.timer(Duration.ofHours(24)))) {
     *     case WaitResult.Signalled s when s.is(Approval.class) -> approve(s.payload(Approval.class));
     *     case WaitResult.Signalled s -> cancel();
     *     case WaitResult.TimedOut t -> expire();
     *     case WaitResult.ChildFinished c -> ...
     * }
     * }</pre>
     */
    WaitResult awaitAny(Wait... waits);

    /** See {@link #awaitAny(Wait...)}. */
    WaitResult awaitAny(List<Wait> waits);

    // -------------------------------------------------------------------------
    // Live state
    // -------------------------------------------------------------------------

    /**
     * Records a non-null {@code value} as the run's current state for {@code value.getClass()}, readable with
     * {@link RunHandle#query(Class)} while the run is in progress.
     */
    @SuppressWarnings("unchecked")
    default void publish(Object value) {
        Objects.requireNonNull(value, "value");
        publish((Class<Object>) value.getClass(), value);
    }

    /**
     * Records {@code value} as the run's current {@code stateType} state, readable with
     * {@link RunHandle#query(Class)} while the run is in progress; {@code null} removes it.
     */
    <V> void publish(Class<V> stateType, @Nullable V value);

    /** Removes the run's current {@code stateType} state. */
    default void clearState(Class<?> stateType) {
        publish(stateType, null);
    }

    // -------------------------------------------------------------------------
    // Task dispatch (Flow -> Task bridge)
    // -------------------------------------------------------------------------

    /** Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#APPEND}, journaled for replay. */
    default <T> PushResult push(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.of(topic, identifier, payload));
    }

    /** Enqueues a key-only task on {@code topic} with {@link io.github.khopland.varde.Insertion#APPEND}, journaled for replay. */
    default PushResult push(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.of(topic, identifier));
    }

    /** Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#REPLACE}, journaled for replay. */
    default <T> PushResult replace(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link io.github.khopland.varde.Insertion#REPLACE}, journaled for replay. */
    default PushResult replace(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.builder(topic, identifier).replace().build());
    }

    /** Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#COALESCE}, journaled for replay. */
    default <T> PushResult coalesce(Class<? extends TopicSpec<T>> topic, String identifier, @Nullable T payload) {
        return push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
    }

    /** Enqueues a key-only task on {@code topic} with {@link io.github.khopland.varde.Insertion#COALESCE}, journaled for replay. */
    default PushResult coalesce(Class<? extends KeyTopicSpec> topic, String identifier) {
        return push(TaskDraft.builder(topic, identifier).coalesce().build());
    }

    /**
     * Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#APPEND}, committed atomically
     * with a journal entry so replays return the recorded {@link PushResult} without pushing again.
     */
    default <T> PushResult push(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, payload));
    }

    /**
     * Enqueues a payload-less task on {@code topic} with {@link io.github.khopland.varde.Insertion#APPEND}, committed
     * atomically with a journal entry so replays do not push again.
     */
    default PushResult push(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.ofInternal(topic.name(), topic.payloadType(), identifier, null));
    }

    /**
     * Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#REPLACE}, committed atomically
     * with a journal entry so replays do not push again.
     */
    default <T> PushResult replace(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).replace().build());
    }

    /**
     * Enqueues a payload-less task on {@code topic} with {@link io.github.khopland.varde.Insertion#REPLACE}, committed
     * atomically with a journal entry so replays do not push again.
     */
    default PushResult replace(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).replace().build());
    }

    /**
     * Enqueues a task on {@code topic} with {@link io.github.khopland.varde.Insertion#COALESCE}, committed atomically
     * with a journal entry so replays do not push again.
     */
    default <T> PushResult coalesce(Topic<T> topic, String identifier, @Nullable T payload) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).payload(payload).coalesce().build());
    }

    /**
     * Enqueues a payload-less task on {@code topic} with {@link io.github.khopland.varde.Insertion#COALESCE},
     * committed atomically with a journal entry so replays do not push again.
     */
    default PushResult coalesce(Topic<Void> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        return push(TaskDraft.builderInternal(topic.name(), topic.payloadType(), identifier).coalesce().build());
    }

    /**
     * Enqueues {@code draft} (for example built via {@link Topic#draft(String, Object)}) atomically with a journal
     * entry so replays return the recorded {@link PushResult} without pushing again.
     */
    <T> PushResult push(TaskDraft<T> draft);

    // -------------------------------------------------------------------------
    // Parallel execution (fan-out / fan-in)
    // -------------------------------------------------------------------------

    /**
     * Runs every branch concurrently on virtual threads, each with its own scoped {@link Flow} journal
     * ({@code branch_path}), and returns their results in input order. Completed steps in one branch survive retries
     * or parks in sibling branches.
     */
    <T> List<T> all(List<ThrowingFunction<Flow, T>> branches) throws Exception;

    /**
     * Maps {@code items} concurrently with a default concurrency bound of 16, returning results in input order.
     * See {@link #mapParallel(List, int, ThrowingBiFunction)}.
     */
    default <A, B> List<B> mapParallel(List<A> items, ThrowingBiFunction<Flow, A, B> mapper) throws Exception {
        return mapParallel(items, 16, mapper);
    }

    /**
     * Maps {@code items} concurrently on virtual threads (at most {@code maxConcurrency} at once), each item with its
     * own scoped {@link Flow} journal, and returns results in input order.
     */
    <A, B> List<B> mapParallel(List<A> items, int maxConcurrency, ThrowingBiFunction<Flow, A, B> mapper)
        throws Exception;

    /**
     * Runs {@code branches} concurrently and returns the result of the first branch to complete. The winning branch
     * index is recorded in the journal so replays deterministically return the same winner.
     *
     * <p>The other branches are interrupted and not waited for. They can record nothing more, but steps they had
     * recorded stay done: a {@link #compensate} registered in a losing branch still runs if this run fails.
     */
    <T> @Nullable T race(List<ThrowingFunction<Flow, T>> branches) throws Exception;

    // -------------------------------------------------------------------------
    // Child workflows
    // -------------------------------------------------------------------------

    /** Starts a child workflow run linked to this parent run with default {@link ChildOptions}. */
    default <I, O> ChildHandle<O> startChild(Workflow<I, O> child, @Nullable I input) {
        return startChild(Objects.requireNonNull(child, "child"), input, ChildOptions.defaults());
    }

    /** Starts a child workflow run linked to this parent run with {@code options}. */
    <I, O> ChildHandle<O> startChild(Workflow<I, O> child, @Nullable I input, ChildOptions options);

    /** Starts a child workflow run linked to this parent run with default {@link ChildOptions}. */
    default <I, O> ChildHandle<O> startChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input) {
        return startChild(child, input, ChildOptions.defaults());
    }

    /**
     * Starts a child workflow run atomically with a journal entry so replays return the same {@link ChildHandle}
     * without starting a second child.
     */
    <I, O> ChildHandle<O> startChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input, ChildOptions options);

    /**
     * Waits until {@code child} reaches a terminal state and returns its {@link RunOutcome}, recording the outcome
     * in the parent's journal for deterministic replay.
     */
    <O> RunOutcome<O> awaitChildOutcome(ChildHandle<O> child);

    /**
     * Waits until {@code child} completes and returns its output, or throws {@link FlowFailedException} if the child
     * failed, was cancelled, or was terminated.
     */
    <O> @Nullable O awaitChild(ChildHandle<O> child);

    /** Convenience for {@code awaitChild(startChild(child, input))}. */
    default <I, O> @Nullable O runChild(Workflow<I, O> child, @Nullable I input) {
        return awaitChild(startChild(child, input));
    }

    /** Convenience for {@code awaitChild(startChild(child, input, options))}. */
    default <I, O> @Nullable O runChild(Workflow<I, O> child, @Nullable I input, ChildOptions options) {
        return awaitChild(startChild(child, input, options));
    }

    /** Convenience for {@code awaitChild(startChild(child, input))}. */
    default <I, O> @Nullable O runChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input) {
        return awaitChild(startChild(child, input));
    }

    /** Convenience for {@code awaitChild(startChild(child, input, options))}. */
    default <I, O> @Nullable O runChild(Class<? extends WorkflowSpec<I, O>> child, @Nullable I input, ChildOptions options) {
        return awaitChild(startChild(child, input, options));
    }

    // -------------------------------------------------------------------------
    // Sagas / compensations
    // -------------------------------------------------------------------------

    /**
     * Registers a compensation action to run in reverse (LIFO) order if this run fails terminally or is cancelled.
     *
     * <p>Each compensation runs at most once and is recorded in the journal ({@link EventKind#COMPENSATION}), so a
     * crash or retry mid-compensation skips actions that already succeeded. If a compensation exhausts retries, the
     * run enters {@link RunStatus#COMPENSATION_FAILED} and can be resumed with {@link FlowAdmin#revive(UUID)}.
     */
    void compensate(String name, ThrowingRunnable action);

    // -------------------------------------------------------------------------
    // Continue-as-new
    // -------------------------------------------------------------------------

    /**
     * Restarts this run in a fresh journal generation with {@code nextInput}, keeping the same {@link #runId()},
     * {@link #businessKey()}, and any unconsumed signals.
     *
     * <p>Use this in long-running entity or loop workflows so the journal stays bounded: the previous generations'
     * journal and consumed signals are deleted. This method never returns normally.
     */
    void continueAsNew(@Nullable Object nextInput);
}
