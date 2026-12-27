@file:JvmName("VardeFlows")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TypeRef
import io.github.khopland.varde.workflow.Flow
import io.github.khopland.varde.workflow.StepOptions
import java.sql.Connection
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import org.jetbrains.annotations.ApiStatus.Experimental

/**
 * A step whose result can be of any type, also one with type parameters:
 * `val lines = flow.stepOf<List<Line>>("lines") { orders.lines(id) }`.
 */
@Experimental
public inline fun <reified R : Any> Flow.stepOf(
    name: String,
    options: StepOptions = StepOptions.defaults(),
    noinline code: () -> R,
): R = step(name, options, object : TypeRef<R>() {}, Flow.Code { code() })

/** [stepOf] for code that suspends. It runs on a virtual thread of the run. */
@Experimental
public inline fun <reified R : Any> Flow.suspendStepOf(
    name: String,
    options: StepOptions = StepOptions.defaults(),
    context: CoroutineContext = EmptyCoroutineContext,
    noinline code: suspend () -> R,
): R = step(name, options, object : TypeRef<R>() {}, Flow.Code { runSuspendingStep(context, code) })

/** [stepOf] for SQL, in the transaction that records the step. */
@Experimental
public inline fun <reified R : Any> Flow.transactOf(
    name: String,
    options: StepOptions = StepOptions.defaults(),
    noinline code: (Connection) -> R,
): R = transact(name, options, object : TypeRef<R>() {}, Flow.TxCode { code(it) })
