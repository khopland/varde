package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.junit.TestTask
import io.github.khopland.varde.junit.VardeExtension
import io.github.khopland.varde.junit.VardeTester
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.time.Duration
import kotlin.time.toJavaDuration
import kotlinx.coroutines.CoroutineScope

/**
 * Creates a DB-free [TestTask] for [topic], [identifier], and optional [payload].
 *
 * Requires `varde-junit` on the classpath.
 */
public fun <T : Any> testTask(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
): TestTask<T> = TestTask.of(topic, identifier, payload)

/** Creates a DB-free [TestTask] on topic `"test"` for [identifier] and optional [payload]. */
public fun <T : Any> testTask(
    identifier: String,
    payload: T? = null,
): TestTask<T> = TestTask.of(identifier, payload)

/** Binds a batch context instance retrievable via [Task.context] under [C]. */
public inline fun <T : Any, reified C : Any> TestTask<T>.withContext(context: C): TestTask<T> =
    withContext(C::class.java, context)

/**
 * Runs a suspending handler block against this [TestTask] with [io.github.khopland.varde.TopicScope]
 * bound, matching engine execution.
 */
public fun <T : Any> TestTask<T>.runSuspend(
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(Task<T>) -> Decision,
): Decision = run(suspendHandler(context, block))

/**
 * Creates a [VardeExtension] configured via a Kotlin DSL block.
 *
 * Requires `varde-junit` on the classpath.
 */
public fun vardeExtension(
    manualProcessing: Boolean = false,
    configure: (@VardeDsl Varde.Builder).() -> Unit = {},
): VardeExtension = VardeExtension.create().apply {
    if (manualProcessing) {
        manualProcessing()
    }
    configure { it.configure() }
}

/**
 * Holds back all topics except [topic] while [block] executes, releasing the hold automatically.
 */
public inline fun <R> VardeTester.claimOnly(
    topic: TopicRef<*>,
    block: () -> R,
): R = claimOnly(topic).use { block() }

/** [VardeTester.advanceClock] with a Kotlin [Duration]. */
public fun VardeTester.advanceClock(duration: Duration): Unit = advanceClock(duration.toJavaDuration())

/** [VardeExtension.advanceClock] with a Kotlin [Duration]. */
public fun VardeExtension.advanceClock(duration: Duration): Unit = advanceClock(duration.toJavaDuration())

/** [VardeExtension.advanceClockWithoutHeartbeat] with a Kotlin [Duration]. */
public fun VardeExtension.advanceClockWithoutHeartbeat(duration: Duration): Unit =
    advanceClockWithoutHeartbeat(duration.toJavaDuration())
