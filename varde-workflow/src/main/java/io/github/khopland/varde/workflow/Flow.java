package io.github.khopland.varde.workflow;

import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TypeRef;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * What a workflow that is written as a plain method does its work with: see {@link FlowHandler}. A run records what each call
 * gives. When it goes on after a wait, a retry or a crash, the method runs again from the top, and the calls that are
 * recorded give back what they gave the first time without doing anything.
 *
 * <p>So the code between the calls runs again, and must make the same choices. It may use the input and what these calls
 * give, but must not read a clock, a random number, a database or a field that changes: do that in a {@link #step step}.
 * If the method makes other calls than the run has recorded, the run is {@link RunStatus#STUCK}, and its error says which
 * step differs and on which line. To change the steps of runs that are under way, use {@link #patched}.
 *
 * <p>A flow belongs to the thread that the method runs on. For steps at the same time, use {@link #fork}. Names may be used
 * again, as in a loop: the second {@code charge} is recorded as {@code charge#2}.
 */
@Experimental
public interface Flow {

    /** The code of a step. */
    @FunctionalInterface
    interface Code<T extends @Nullable Object> {
        T run() throws Exception;
    }

    /** The code of a step that gives nothing. */
    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }

    /** The SQL of a step. */
    @FunctionalInterface
    interface TxCode<T extends @Nullable Object> {
        T run(Connection connection) throws Exception;
    }

    /** The SQL of a step that gives nothing. */
    @FunctionalInterface
    interface TxAction {
        void run(Connection connection) throws Exception;
    }

    /** The code of a {@link #fork}, which must use the flow that it gets. */
    @FunctionalInterface
    interface Branch<T extends @Nullable Object> {
        T run(Flow flow) throws Exception;
    }

    /** What to do for one of several items, on a flow of its own. */
    @FunctionalInterface
    interface ItemBranch<E extends @Nullable Object, T extends @Nullable Object> {
        T run(Flow flow, E item) throws Exception;
    }

    /** {@link ItemBranch} that gives nothing. */
    @FunctionalInterface
    interface ItemAction<E extends @Nullable Object> {
        void run(Flow flow, E item) throws Exception;
    }

    /** Something that goes on beside the method: a branch or a child. */
    interface Fork<T extends @Nullable Object> {

        /**
         * Waits for it to end and returns what it gives. Throws what the branch threw, or a {@link StepFailedException} if
         * the child did not complete.
         */
        T join();
    }

    // ---- steps ----

    /**
     * Runs code and records what it returns. If a node dies meanwhile the code runs again, so it runs at least once: give
     * {@link #idempotencyKey()} to what must not repeat.
     *
     * <p>The class of the result is recorded with it. Use {@link #stepList} for a list, and
     * {@link #step(String, TypeRef, Code)} for another result with type parameters.
     *
     * @throws StepFailedException if the code has failed and is not to be tried again. Catch it to go on in another way
     */
    @SuppressWarnings("FunctionalInterfaceClash") // as in ExecutorService.submit, a lambda that returns something is Code
    default <T extends @Nullable Object> T step(String name, Code<T> code) {
        return step(name, StepOptions.defaults(), code);
    }

    @SuppressWarnings("FunctionalInterfaceClash")
    default void step(String name, Action code) {
        step(name, StepOptions.defaults(), code);
    }

    /** For a result with type parameters: {@code flow.step("lines", new TypeRef<List<Line>>() {}, () -> ...)}. */
    default <T> T step(String name, TypeRef<T> type, Code<T> code) {
        return step(name, StepOptions.defaults(), type, code);
    }

    @SuppressWarnings("FunctionalInterfaceClash")
    <T extends @Nullable Object> T step(String name, StepOptions options, Code<T> code);

    @SuppressWarnings("FunctionalInterfaceClash")
    void step(String name, StepOptions options, Action code);

    <T> T step(String name, StepOptions options, TypeRef<T> type, Code<T> code);

    /**
     * A step that gives a list: {@code flow.stepList("lines", Line.class, () -> ...)}. It records the same as
     * {@code flow.step("lines", new TypeRef<List<Line>>() {}, () -> ...)}, so one can take the place of the other.
     */
    default <E> List<E> stepList(String name, Class<E> elementType, Code<List<E>> code) {
        return stepList(name, StepOptions.defaults(), elementType, code);
    }

    @SuppressWarnings("unchecked") // the type is that of a List<E>
    default <E> List<E> stepList(String name, StepOptions options, Class<E> elementType, Code<List<E>> code) {
        return step(name, options, (TypeRef<List<E>>) TypeRef.listOf(elementType), code);
    }

    /** Runs SQL in the transaction that records the step, so that it takes effect exactly once. */
    default <T extends @Nullable Object> T transact(String name, TxCode<T> code) {
        return transact(name, StepOptions.defaults(), code);
    }

    /** {@link #transact(String, TxCode)} for SQL that gives nothing. */
    default void transactVoid(String name, TxAction code) {
        transactVoid(name, StepOptions.defaults(), code);
    }

    default <T> T transact(String name, TypeRef<T> type, TxCode<T> code) {
        return transact(name, StepOptions.defaults(), type, code);
    }

    <T extends @Nullable Object> T transact(String name, StepOptions options, TxCode<T> code);

    void transactVoid(String name, StepOptions options, TxAction code);

    <T> T transact(String name, StepOptions options, TypeRef<T> type, TxCode<T> code);

    /** {@link #stepList} for SQL. */
    default <E> List<E> transactList(String name, Class<E> elementType, TxCode<List<E>> code) {
        return transactList(name, StepOptions.defaults(), elementType, code);
    }

    @SuppressWarnings("unchecked") // the type is that of a List<E>
    default <E> List<E> transactList(String name, StepOptions options, Class<E> elementType, TxCode<List<E>> code) {
        return transact(name, options, (TypeRef<List<E>>) TypeRef.listOf(elementType), code);
    }

    /**
     * Says how to undo the step or child just before this. If the run fails or is cancelled, what it has done is undone, the
     * last first.
     */
    void compensate(String name, Action undo);

    /** Pushes a task together with the record of this step. */
    void push(String name, TaskDraft<?> draft);

    /** Publishes what {@link RunHandle#query} answers for the class of {@code state}. */
    void publish(Object state);

    // ---- waiting ----

    /** Waits without holding a thread, also while nodes come and go. */
    default void sleep(Duration duration) {
        sleep("sleep", duration);
    }

    void sleep(String name, Duration duration);

    default void sleepUntil(Instant time) {
        sleepUntil("sleep", time);
    }

    void sleepUntil(String name, Instant time);

    /**
     * Waits for a signal of this type, without holding a thread. A signal that came before counts. It is null only if it was
     * sent with null.
     */
    <S> S await(String name, Class<S> signalType);

    /**
     * Like {@link #await(String, Class)}, for no longer than {@code timeout}.
     *
     * @throws AwaitTimeoutException if no signal came in time, which fails the run unless you catch it
     */
    <S> S await(String name, Class<S> signalType, Duration timeout);

    /** Waits for the first of several signals and timers. */
    WaitResult awaitAny(String name, Wait... waits);

    // ---- beside the method ----

    /**
     * Runs a branch at the same time as what comes after this. A branch may do all that the method may, with the flow that
     * it gets. The method does not end before its branches have, and fails if one that it did not join has failed.
     */
    <T extends @Nullable Object> Fork<T> fork(String name, Branch<T> branch);

    /**
     * Joins all of these and returns what they give, in the same order. If some have failed, it throws what the first of them
     * threw, with those of the others as suppressed exceptions, when all have ended.
     */
    default <T extends @Nullable Object> List<T> joinAll(Collection<? extends Fork<? extends T>> forks) {
        List<T> results = new ArrayList<>();
        RuntimeException failure = null;
        for (Fork<? extends T> fork : forks) {
            try {
                results.add(fork.join());
            } catch (RuntimeException e) {
                failure = Strand.together(failure, e);
            }
        }
        if (failure != null) {
            throw failure;
        }
        return Collections.unmodifiableList(results);
    }

    /**
     * Runs branches at the same time, and returns what the first one gives that ends. If it throws, this throws the same. The
     * others are interrupted; what they have done stays, and is undone only if the run fails later.
     *
     * <pre>{@code
     * String answer = flow.race("answer",
     *     branch -> branch.await("reply", Reply.class).text(),
     *     branch -> {
     *         branch.sleep(Duration.ofHours(1));
     *         return "none";
     *     });
     * }</pre>
     *
     * <p>The run records which branch it was before it does anything more, and keeps to that. A branch that sleeps can't cut
     * a step short that runs in another: give that step a {@link StepOptions#timeout}.
     */
    <T extends @Nullable Object> T race(String name, List<? extends Branch<? extends T>> branches);

    default <T extends @Nullable Object> T race(String name, Branch<? extends T> one, Branch<? extends T> two) {
        return race(name, List.<Branch<? extends T>>of(one, two));
    }

    default <T extends @Nullable Object> T race(
        String name, Branch<? extends T> one, Branch<? extends T> two, Branch<? extends T> three
    ) {
        return race(name, List.<Branch<? extends T>>of(one, two, three));
    }

    /**
     * Runs a branch for each item, and returns what they give in the order of the items. No more than {@code atOnce} have
     * begun and not ended at any time, and one that waits for a signal counts too. Each time the method runs it must have the
     * same items in the same order, so take them from the input or a step.
     *
     * <pre>{@code
     * List<Label> labels = flow.mapParallel("line", order.lines(), 4, (branch, line) -> {
     *     branch.step("reserve", () -> stock.reserve(line));
     *     return branch.step("label", () -> printer.label(line));
     * });
     * }</pre>
     *
     * <p>When a branch throws, no other begins. This then throws the same when those that had begun have ended.
     */
    <E extends @Nullable Object, T extends @Nullable Object> List<T> mapParallel(
        String name, Collection<? extends E> items, int atOnce, ItemBranch<? super E, ? extends T> code
    );

    /** {@link #mapParallel(String, Collection, int, ItemBranch)} where branches that only wait hold no others back. */
    <E extends @Nullable Object, T extends @Nullable Object> List<T> mapParallel(
        String name, Collection<? extends E> items, ItemBranch<? super E, ? extends T> code
    );

    /** {@link #mapParallel(String, Collection, int, ItemBranch)} for branches that give nothing. */
    default <E extends @Nullable Object> void forEachParallel(
        String name, Collection<? extends E> items, int atOnce, ItemAction<? super E> code
    ) {
        List<?> _ = this.<E, @Nullable Object>mapParallel(name, items, atOnce, (flow, item) -> {
            code.run(flow, item);
            return null;
        });
    }

    /** {@link #mapParallel(String, Collection, ItemBranch)} for branches that give nothing. */
    default <E extends @Nullable Object> void forEachParallel(
        String name, Collection<? extends E> items, ItemAction<? super E> code
    ) {
        List<?> _ = this.<E, @Nullable Object>mapParallel(name, items, (flow, item) -> {
            code.run(flow, item);
            return null;
        });
    }

    /**
     * Starts a run of another workflow and waits for its result.
     *
     * @throws StepFailedException if the child fails or is cancelled
     */
    default <I, O> O child(String name, Class<? extends WorkflowSpec<I, O>> workflow, @Nullable I input) {
        return startChild(name, workflow, ChildOptions.defaults(), input).join();
    }

    /** Starts a run of another workflow and goes on. Nothing waits for one that is not joined. */
    default <I, O> Fork<O> startChild(String name, Class<? extends WorkflowSpec<I, O>> workflow, @Nullable I input) {
        return startChild(name, workflow, ChildOptions.defaults(), input);
    }

    <I, O> Fork<O> startChild(
        String name, Class<? extends WorkflowSpec<I, O>> workflow, ChildOptions options, @Nullable I input
    );

    // ---- the run ----

    /**
     * Whether the run takes the code that a change has added here: true for a run that gets here with it, and false for one
     * that had already recorded something after this point. The run keeps to the answer.
     *
     * <pre>{@code
     * if (flow.patched("fraud-check")) {
     *     flow.step("score", () -> fraud.score(order));
     * }
     * }</pre>
     *
     * <p>When no run is left that got false, the code can stay without the {@code if}.
     */
    boolean patched(String changeId);

    /**
     * Ends the run here and starts it over with new input and an empty journal. Signals that no wait has taken stay. It
     * never returns; {@code throw flow.continueAsNew(next)} tells the compiler so.
     */
    RuntimeException continueAsNew(@Nullable Object nextInput);

    /** The id of the run. */
    UUID runId();

    String businessKey();

    /** The headers that the run was started with, and those it got from what started it. They stay the same. */
    Map<String, String> headers();

    /** The header of a key, or empty if the run doesn't have it. */
    default <V> Optional<V> header(HeaderKey<V> key) {
        return Optional.ofNullable(headers().get(key.name())).map(key::decode);
    }

    /** {@link WorkflowOptions#version} when the run started. */
    int workflowVersion();

    /** When the last call before this was recorded, or else when the run was created. The same each time the method runs. */
    Instant now();

    /** The key of the step that runs on this thread, the same each time it is tried: {@code workflow/run/step}. */
    default String idempotencyKey() {
        return Workflow.currentIdempotencyKey().orElseThrow(() ->
            new IllegalStateException("There is an idempotency key only in the code of a step"));
    }
}
