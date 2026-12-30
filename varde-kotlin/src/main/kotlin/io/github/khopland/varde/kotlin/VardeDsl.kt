package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import javax.sql.DataSource
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlinx.coroutines.CoroutineScope

/** Marks Varde Kotlin DSL builders to prevent accidental receiver leakage across nested scopes. */
@DslMarker
@Target(AnnotationTarget.CLASS, AnnotationTarget.TYPE)
public annotation class VardeDsl

/** Builds a [Varde] engine for [dataSource] using a Kotlin DSL block. */
public fun varde(
    dataSource: DataSource,
    block: (@VardeDsl Varde.Builder).() -> Unit,
): Varde = Varde.builder(dataSource).apply(block).build()

/** Builds a [TopicOptions] instance using a Kotlin DSL block. */
public fun topicOptions(block: (@VardeDsl TopicOptions.Builder).() -> Unit): TopicOptions =
    TopicOptions.builder().apply(block).build()

/** Builds a [RetryPolicy] instance starting from [RetryPolicy.standard] defaults. */
public fun retryPolicy(block: (@VardeDsl RetryPolicy.Builder).() -> Unit): RetryPolicy =
    RetryPolicy.builder().apply(block).build()

/** Configures this topic's [RetryPolicy] using a Kotlin DSL block. */
public fun TopicOptions.Builder.retryPolicy(
    block: (@VardeDsl RetryPolicy.Builder).() -> Unit,
): TopicOptions.Builder = retryPolicy(RetryPolicy.builder().apply(block).build())

/** Marks exception type [E] as an immediate dead-letter failure. */
public inline fun <reified E : Throwable> RetryPolicy.Builder.deadLetterAt(): RetryPolicy.Builder =
    deadLetterAt(E::class.java)

/** Marks exception type [E] as an uncounted retry failure. */
public inline fun <reified E : Throwable> RetryPolicy.Builder.notCounting(): RetryPolicy.Builder =
    notCounting(E::class.java)

/** Returns a copy of this policy that dead-letters exception type [E] immediately. */
public inline fun <reified E : Throwable> RetryPolicy.deadLetterAt(): RetryPolicy =
    deadLetterAt(E::class.java)

/** Returns a copy of this policy that retries exception type [E] without consuming an attempt. */
public inline fun <reified E : Throwable> RetryPolicy.notCounting(): RetryPolicy =
    notCounting(E::class.java)

/** Configures engine-wide default [TopicOptions] with a receiver DSL block. */
public fun Varde.Builder.defaultOptions(
    block: (@VardeDsl TopicOptions.Builder).() -> Unit,
): Varde.Builder = defaultTopicOptions { it.block() }

/** Overrides [TopicOptions] for [topic] with a receiver DSL block. */
public fun Varde.Builder.overrideOptions(
    topic: TopicRef<*>,
    block: (@VardeDsl TopicOptions.Builder).() -> Unit,
): Varde.Builder = overrideTopicOptions(topic) { it.block() }

/**
 * Registers a single-task handler for [topic] on this builder with receiver-style [options].
 * Pass `options = { ... }` by name so Kotlin selects this extension over Java's `Consumer` overload.
 */
public fun <T : Any> Varde.Builder.topic(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (Task<T>) -> Decision,
): Varde.Builder = handler(topicHandler(topic, options, block))

/**
 * Registers a batch handler for [topic] on this builder with receiver-style [options].
 * Pass `options = { ... }` by name so Kotlin selects this extension over Java's `Consumer` overload.
 */
public fun <T : Any> Varde.Builder.batchTopic(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (List<Task<T>>) -> Map<Long, Decision>,
): Varde.Builder = handler(batchTopicHandler(topic, options, block))

/** Registers a suspending single-task handler for [topic] on this builder. */
public fun <T : Any> Varde.Builder.suspendTopic(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(Task<T>) -> Decision,
): Varde.Builder = handler(suspendHandler(topic, options, context, block))

/** Registers a suspending batch handler for [topic] on this builder. */
public fun <T : Any> Varde.Builder.suspendBatchTopic(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(List<Task<T>>) -> Map<Long, Decision>,
): Varde.Builder = handler(suspendBatchHandler(topic, options, context, block))

/**
 * Registers a single-task handler for [topic] before [Varde.start].
 * Pass `options = { ... }` by name so Kotlin selects this extension over Java's `Consumer` overload.
 */
public fun <T : Any> Varde.register(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (Task<T>) -> Decision,
) {
    register(topicHandler(topic, options, block))
}

/**
 * Registers a batch handler for [topic] before [Varde.start].
 * Pass `options = { ... }` by name so Kotlin selects this extension over Java's `Consumer` overload.
 */
public fun <T : Any> Varde.registerBatch(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: (List<Task<T>>) -> Map<Long, Decision>,
) {
    register(batchTopicHandler(topic, options, block))
}

/** Registers a suspending single-task handler for [topic] before [Varde.start]. */
public fun <T : Any> Varde.registerSuspend(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(Task<T>) -> Decision,
) {
    register(suspendHandler(topic, options, context, block))
}

/** Registers a suspending batch handler for [topic] before [Varde.start]. */
public fun <T : Any> Varde.registerSuspendBatch(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    context: CoroutineContext = EmptyCoroutineContext,
    block: suspend CoroutineScope.(List<Task<T>>) -> Map<Long, Decision>,
) {
    register(suspendBatchHandler(topic, options, context, block))
}
