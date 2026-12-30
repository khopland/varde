package io.github.khopland.varde.kotlin

import io.github.khopland.varde.BatchHandler
import io.github.khopland.varde.BatchTopicHandler
import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskHandler
import io.github.khopland.varde.TopicHandler
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking

/**
 * Creates a [TopicHandler] bound to [topic] with optional [TopicOptions] configuration.
 */
public fun <T : Any> topicHandler(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (Task<T>) -> Decision,
): TopicHandler<T> = TopicHandler.of(topic, { it.options() }, TaskHandler { task -> block(task) })

/**
 * Creates a [BatchTopicHandler] bound to [topic] with optional [TopicOptions] configuration.
 */
public fun <T : Any> batchTopicHandler(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (List<Task<T>>) -> Map<Long, Decision>,
): BatchTopicHandler<T> =
    BatchTopicHandler.of(topic, { it.options() }, BatchHandler { batch -> block(batch) })

/**
 * Creates a suspending [TopicHandler] for [topic].
 *
 * The handler runs inside [runBlocking] on Varde's virtual thread so suspension parks the virtual
 * thread without holding a database connection, and thread interruption (from `executionTimeout`,
 * `batchDeadline`, cancellation, or shutdown) cancels the coroutine tree cooperatively.
 *
 * With the default [EmptyCoroutineContext], coroutines stay on Varde's virtual thread where
 * [io.github.khopland.varde.TopicScope], SLF4J MDC, and observer scopes remain bound. When
 * switching dispatchers (for example via `withContext`), stage follow-up work on the [Task]
 * parameter directly (`task.push(...)`, `task.draft(...)`).
 */
public fun <T : Any> suspendHandler(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(Task<T>) -> Decision,
): TopicHandler<T> = TopicHandler.of(
    topic,
    { it.options() },
    suspendHandler(context, block),
)

/**
 * Creates a topic-less suspending [TaskHandler] backed by [runBlocking] on Varde's virtual thread.
 */
public fun <T : Any> suspendHandler(
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(Task<T>) -> Decision,
): TaskHandler<T> = TaskHandler { task ->
    runBlocking(context) { block(task) }
}

/**
 * Creates a suspending [BatchTopicHandler] for [topic] backed by [runBlocking] on Varde's virtual thread.
 */
public fun <T : Any> suspendBatchHandler(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(List<Task<T>>) -> Map<Long, Decision>,
): BatchTopicHandler<T> = BatchTopicHandler.of(
    topic,
    { it.options() },
    suspendBatchHandler(context, block),
)

/**
 * Creates a topic-less suspending [BatchHandler] backed by [runBlocking] on Varde's virtual thread.
 */
public fun <T : Any> suspendBatchHandler(
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(List<Task<T>>) -> Map<Long, Decision>,
): BatchHandler<T> = BatchHandler { batch ->
    runBlocking(context) { block(batch) }
}

/**
 * Base class for class-based suspending [TopicHandler] implementations (such as Spring `@Component` beans).
 *
 * Runs [handleSuspending] inside [runBlocking] on Varde's virtual thread so suspension parks the
 * virtual thread and thread interruption cancels the coroutine cooperatively.
 */
public abstract class SuspendTopicHandler<T : Any>(
    private val context: CoroutineContext = EmptyCoroutineContext,
) : TopicHandler<T> {

    final override fun handle(task: Task<T>): Decision = runBlocking(context) {
        handleSuspending(task)
    }

    /** Handles [task] inside a coroutine running on Varde's virtual thread. */
    public abstract suspend fun handleSuspending(task: Task<T>): Decision
}

/**
 * Base class for class-based suspending [BatchTopicHandler] implementations.
 *
 * Runs [handleSuspending] inside [runBlocking] on Varde's virtual thread so suspension parks the
 * virtual thread and thread interruption cancels the coroutine cooperatively.
 */
public abstract class SuspendBatchTopicHandler<T : Any>(
    private val context: CoroutineContext = EmptyCoroutineContext,
) : BatchTopicHandler<T> {

    final override fun handle(batch: List<Task<T>>): Map<Long, Decision> = runBlocking(context) {
        handleSuspending(batch)
    }

    /** Handles [batch] inside a coroutine running on Varde's virtual thread. */
    public abstract suspend fun handleSuspending(batch: List<Task<T>>): Map<Long, Decision>
}
