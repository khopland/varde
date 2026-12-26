@file:JvmName("VardeFlows")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TypeRef
import io.github.khopland.varde.workflow.Flow
import io.github.khopland.varde.workflow.StepOptions
import java.sql.Connection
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

/** [stepOf] for SQL, in the transaction that records the step. */
@Experimental
public inline fun <reified R : Any> Flow.transactOf(
    name: String,
    options: StepOptions = StepOptions.defaults(),
    noinline code: (Connection) -> R,
): R = transact(name, options, object : TypeRef<R>() {}, Flow.TxCode { code(it) })
