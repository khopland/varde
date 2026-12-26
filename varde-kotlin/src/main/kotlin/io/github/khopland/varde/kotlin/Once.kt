@file:JvmName("VardeOnce")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Task
import io.github.khopland.varde.TypeRef
import kotlin.coroutines.EmptyCoroutineContext
import org.jetbrains.annotations.ApiStatus.Experimental

/**
 * Runs [action] and saves its result with the task, so that a later attempt gets it back instead of running it again, as
 * [Task.once] does: `val charge = task.onceOf<Charge>("charge") { payments.charge(order) }`.
 */
@Experimental
@Suppress("UNCHECKED_CAST") // null if the action gave null, and then R allows it
public inline fun <reified R> Task<*>.onceOf(step: String, noinline action: () -> R): R =
    once<Any, Throwable>(step, object : TypeRef<R & Any>() {} as TypeRef<Any>, action as () -> Any) as R

/** Like [onceOf], for code that suspends. It keeps its thread, which should be the virtual thread of the task. */
@Experimental
public suspend inline fun <reified R> Task<*>.suspendOnce(step: String, noinline action: suspend () -> R): R =
    onceOf(step) { runSuspendingStep(EmptyCoroutineContext, action) }
