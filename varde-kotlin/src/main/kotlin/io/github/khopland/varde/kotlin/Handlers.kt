@file:JvmName("VardeHandlers")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicHandler
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicSpec
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.reflect.KClass
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import org.jetbrains.annotations.ApiStatus.Experimental

/** Marks the builders of this module, so that a lambda of one can't call the builder around it by mistake. */
@DslMarker
public annotation class VardeDsl

/**
 * A handler of [topic]:
 *
 * ```
 * val orders = topicHandler(Orders::class, { concurrency(4) }) { task -> ship(task.payload()); Decision.success() }
 * ```
 */
@Experimental
public fun <T : Any> topicHandler(
    topic: KClass<out TopicSpec<T>>,
    options: TopicOptions.Builder.() -> Unit = {},
    handle: (Task<T>) -> Decision,
): TopicHandler<T> = TopicHandler.forTopic(topic.java).configure { it.options() }.handle { handle(it) }

/**
 * A handler of [topic] whose code suspends. Each task runs it in [runBlocking] on the virtual thread that Varde runs the
 * task on, so a suspension parks only that virtual thread, and coroutines it starts in its [CoroutineScope], such as with
 * `async`, end before the task does. [context]
 * is added to the coroutine's, for example a `CoroutineName` or the elements that a tracing library needs.
 *
 * ```
 * val orders = suspendHandler(Orders::class) { task -> client.ship(task.payload()); Decision.success() }
 * ```
 */
@Experimental
public fun <T : Any> suspendHandler(
    topic: KClass<out TopicSpec<T>>,
    options: TopicOptions.Builder.() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    handle: suspend CoroutineScope.(Task<T>) -> Decision,
): TopicHandler<T> = TopicHandler.forTopic(topic.java).configure { it.options() }.handle { task ->
    runBlocking(context) { handle(task) }
}

/**
 * A [TopicHandler] whose code suspends, for a handler that is a class of its own. The topic is named after the class,
 * as for any other handler, and takes payloads of type [T].
 *
 * ```
 * class ShipOrderHandler(private val client: ShippingClient) : SuspendTopicHandler<Order>() {
 *     override suspend fun handleSuspending(task: Task<Order>): Decision {
 *         client.ship(task.payload()!!)
 *         return Decision.success()
 *     }
 * }
 * ```
 */
@Experimental
public abstract class SuspendTopicHandler<T : Any> : TopicHandler<T> {

    /** Handles one task, as [TopicHandler.handle] does. */
    public abstract suspend fun handleSuspending(task: Task<T>): Decision

    /** What is added to the context of the coroutine that runs [handleSuspending]. */
    protected open val coroutineContext: CoroutineContext get() = EmptyCoroutineContext

    final override fun handle(task: Task<T>): Decision = runSuspending(coroutineContext) { handleSuspending(task) }
}

/** Runs [block] on this thread, which is the virtual thread of a task, and gives back what it returns or throws. */
internal fun <R> runSuspending(context: CoroutineContext, block: suspend () -> R): R = runBlocking(context) { block() }

/** [runSuspending] for inline functions, which may only call what is public or published. */
@PublishedApi
internal fun <R> runSuspendingStep(context: CoroutineContext, block: suspend () -> R): R = runSuspending(context, block)
