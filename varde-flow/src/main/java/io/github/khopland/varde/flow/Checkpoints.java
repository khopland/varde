package io.github.khopland.varde.flow;

import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.flow.FlowFn.ThrowingConsumer;
import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowFn.ThrowingSupplier;

/**
 * Resumable steps inside one Varde task handler (Tier 3), handed to a {@link CheckpointedHandler}.
 *
 * <p>Each step is identified by its position in the handler ({@code seq} 1, 2, 3, ...). The first time a step
 * completes, its result is stored in {@code varde.flow_checkpoint}; when the task runs again (a retry, a revived
 * dead letter, or another node after a lease loss) completed steps return their stored result without running,
 * and execution continues from the first step that has none. The checkpoints are deleted in the same transaction
 * that records the task's success.
 *
 * <p>Preferred style: wrap collaborator interfaces with {@link #use(Object)}, so every method call is a step named
 * {@code "Interface.method"} whose result type comes from the method's generic signature. Lambdas work too:
 * <pre>{@code
 * flows.checkpointed((task, cp) -> {
 *     byte[] pdf = cp.use(renderer).render(task.payload().invoiceId());
 *     String url = cp.call("upload", key -> s3.put(task.identifier(), pdf, key));
 *     cp.run("email", () -> mailer.send(task.payload().email(), url));
 *     return Decision.success();
 * })
 * }</pre>
 *
 * <h2>Rules</h2>
 * <ul>
 *   <li>Run steps in the same order on every attempt. A step whose name differs from the stored checkpoint at the
 *       same position fails with {@link CheckpointException} and dead-letters the task (its checkpoints are kept).</li>
 *   <li>Steps run sequentially on the handler's thread: they cannot be nested or run concurrently.</li>
 *   <li>Code between steps runs on every attempt; put side effects inside steps.</li>
 *   <li>A step runs at least once: if the process dies after the side effect but before its checkpoint is saved,
 *       it runs again. Pass {@link Flow#currentIdempotencyKey()} (or the key {@link #call} hands you) to external
 *       APIs to make that safe.</li>
 *   <li>Results are stored with the engine's {@link io.github.khopland.varde.PayloadCodecs} (or
 *       {@link VardeFlows.Builder#checkpointCodecs}). The runtime class of each result is stored with it, so plain
 *       values and records need no type information. A non-empty {@code Collection}, {@code Map} or
 *       {@code Optional} needs its element type: return it from an interface method used through {@link #use},
 *       or pass a {@link TypeRef} to {@link #step(String, TypeRef, ThrowingSupplier)}. Empty ones are fine.</li>
 * </ul>
 */
public interface Checkpoints {

    /**
     * Wraps {@code service} in a proxy implementing all of its interfaces, whose method calls are steps named
     * {@code "Interface.method"}. The generic return type of the method ({@code List<Invoice>},
     * {@code Map<String, Price>}) is used to store and replay the result. {@code void} methods are steps without a
     * result. {@code equals}, {@code hashCode} and {@code toString} are not steps.
     *
     * @throws IllegalArgumentException if {@code service} implements no interface
     */
    <S> S use(S service);

    /** A step named {@code "step"}; see {@link #step(String, ThrowingSupplier)}. */
    <T> T step(ThrowingSupplier<T> action) throws Exception;

    /**
     * Runs {@code action} once and returns its result, or returns the result stored by an earlier attempt. The
     * result type is captured from the returned value's runtime class.
     */
    <T> T step(String name, ThrowingSupplier<T> action) throws Exception;

    /** Like {@link #step(String, ThrowingSupplier)}, storing and replaying the result as {@code type}. */
    <T> T step(String name, TypeRef<T> type, ThrowingSupplier<T> action) throws Exception;

    /** A step without a result named {@code "run"}; see {@link #run(String, ThrowingRunnable)}. */
    void run(ThrowingRunnable action) throws Exception;

    /** Runs {@code action} once; later attempts skip it. */
    void run(String name, ThrowingRunnable action) throws Exception;

    /** A step named {@code "call"}; see {@link #call(String, ThrowingFunction)}. */
    <T> T call(ThrowingFunction<String, T> action) throws Exception;

    /**
     * Like {@link #step(String, ThrowingSupplier)}, passing the step's idempotency key
     * ({@code "<topic>:<taskId>:<seq>"}, the same as {@link Flow#currentIdempotencyKey()}) to {@code action}.
     */
    <T> T call(String name, ThrowingFunction<String, T> action) throws Exception;

    /** Like {@link #call(String, ThrowingFunction)}, storing and replaying the result as {@code type}. */
    <T> T call(String name, TypeRef<T> type, ThrowingFunction<String, T> action) throws Exception;

    /** A step without a result named {@code "call"}; see {@link #callVoid(String, ThrowingConsumer)}. */
    void callVoid(ThrowingConsumer<String> action) throws Exception;

    /** Like {@link #run(String, ThrowingRunnable)}, passing the step's idempotency key to {@code action}. */
    void callVoid(String name, ThrowingConsumer<String> action) throws Exception;
}
