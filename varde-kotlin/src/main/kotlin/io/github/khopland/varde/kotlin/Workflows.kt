@file:JvmName("VardeWorkflowBuilders")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.workflow.Workflow
import io.github.khopland.varde.workflow.WorkflowOptions
import io.github.khopland.varde.workflow.WorkflowSpec
import java.time.Duration
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.reflect.KClass
import org.jetbrains.annotations.ApiStatus.Experimental

/**
 * A [Workflow] for [spec], with `varde-workflow` on the class path:
 *
 * ```
 * val fulfilment = workflow(OrderFlow::class) {
 *     configure { batchSize(50) }
 *     step<Charge>("charge") { run, _ -> payments.charge(run.input()!!, run.idempotencyKey()) }
 *     retry(RetryPolicy.standard().attempts(5))
 *     sleep("cooldown", Duration.ofHours(1))
 *     doStep("notify") { run, ctx -> mail.receipt(ctx.require(run, Charge::class.java)) }
 *     returns { run, ctx -> Receipt(ctx.require(run, Charge::class.java)) }
 * }
 * ```
 *
 * A workflow that doesn't call [WorkflowScope.returns] returns nothing.
 */
@Experimental
public fun <I : Any, O : Any> workflow(spec: KClass<out WorkflowSpec<I, O>>, steps: WorkflowScope<I, O>.() -> Unit): Workflow<I, O> {
    val scope = WorkflowScope(Workflow.forSpec(spec.java))
    scope.steps()
    return scope.result ?: scope.builder.build()
}

/** The steps of a [workflow], in the order they run. */
@Experimental
@VardeDsl
public class WorkflowScope<I : Any, O : Any> internal constructor(private val steps: Workflow.Builder<I, O>) {

    internal var result: Workflow<I, O>? = null

    @PublishedApi
    internal val builder: Workflow.Builder<I, O>
        get() {
            check(result == null) { "returns { } must be the last call in a workflow: what comes after it would be left out" }
            return steps
        }

    /** Sets the workflow's options, starting from the defaults. */
    public fun configure(options: WorkflowOptions.Builder.() -> Unit) {
        builder.configure { it.options() }
    }

    /** A step whose result, of type [V], is recorded, and which later steps read with `ctx.require(run, V::class.java)`. */
    public inline fun <reified V : Any> step(name: String, noinline step: (Workflow.Run<I>, Workflow.Context) -> V?) {
        builder.step(name, V::class.java) { run, ctx -> step(run, ctx) }
    }

    /** Like [step], for code that suspends. It runs on the virtual thread of the run. */
    public inline fun <reified V : Any> suspendStep(
        name: String,
        context: CoroutineContext = EmptyCoroutineContext,
        noinline step: suspend (Workflow.Run<I>, Workflow.Context) -> V?,
    ) {
        builder.step(name, V::class.java) { run, ctx -> runSuspendingStep(context) { step(run, ctx) } }
    }

    /** A step that records only that it ran. */
    public fun doStep(name: String, action: (Workflow.Run<I>, Workflow.Context) -> Unit) {
        builder.doStep(name) { run, ctx -> action(run, ctx) }
    }

    /** Waits for [duration], without holding a thread or a connection. */
    public fun sleep(name: String, duration: Duration) {
        builder.sleep(name, duration)
    }

    /** How the step before this one is retried. */
    public fun retry(policy: RetryPolicy) {
        builder.retry(policy)
    }

    /** How long the step before this one may take. */
    public fun timeout(timeout: Duration) {
        builder.timeout(timeout)
    }

    /** What the workflow returns, once all steps have run. Must come last. */
    public fun returns(output: (Workflow.Run<I>, Workflow.Context) -> O?) {
        result = builder.returns { run, ctx -> output(run, ctx) }
    }

    /** The Java builder, for what this one lacks: `java { stepBatch("load", Customer::class.java) { runs, ctx -> ... } }`. */
    public fun java(steps: Workflow.Builder<I, O>.() -> Unit) {
        builder.steps()
    }
}

/** [runSuspending] for inline functions, which may only call what is public or published. */
@PublishedApi
internal fun <R> runSuspendingStep(context: CoroutineContext, block: suspend () -> R): R = runSuspending(context, block)
