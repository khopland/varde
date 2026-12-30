package io.github.khopland.varde.kotlin

import io.github.khopland.varde.HeaderKey
import io.github.khopland.varde.PushResult
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.Topic
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde

/**
 * Builds a [TaskDraft] for [topic] and [identifier] with optional [payload] and draft configuration.
 */
public fun <T : Any> taskDraft(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit = {},
): TaskDraft<T> = TaskDraft.builder(topic, identifier).payload(payload).apply(block).build()

/**
 * Configures and pushes a task draft on [topic] via this [Varde] instance.
 *
 * Automatically stages onto the active [io.github.khopland.varde.TopicScope] task when called
 * inside a handler (returning `null`).
 */
public fun <T : Any> Varde.draft(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl Topic.DraftBuilder<T, PushResult?>).() -> Unit,
): PushResult? = draft(topic, identifier, payload).apply(block).push()

/**
 * Configures and pushes a task draft on [topic] via this explicit-connection [Varde.Pusher].
 */
public fun <T : Any> Varde.Pusher.draft(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl Topic.DraftBuilder<T, PushResult>).() -> Unit,
): PushResult = draft(topic, identifier, payload).apply(block).push()

/**
 * Configures and pushes a task draft via this [Topic] handle.
 */
public fun <T : Any> Topic<T>.draft(
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl Topic.DraftBuilder<T, PushResult?>).() -> Unit,
): PushResult? = draft(identifier, payload).apply(block).push()

/**
 * Configures and pushes a task draft via this explicit-connection [Topic.ConnectionPusher].
 */
public fun <T : Any> Topic.ConnectionPusher<T>.draft(
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl Topic.DraftBuilder<T, PushResult>).() -> Unit,
): PushResult = draft(identifier, payload).apply(block).push()

/**
 * Configures and stages a downstream task draft directly on this [Task].
 */
public fun <C : Any> Task<*>.draft(
    topic: TopicRef<C>,
    identifier: String,
    payload: C? = null,
    block: (@VardeDsl TaskDraft.Builder<C>).() -> Unit,
) {
    push(taskDraft(topic, identifier, payload, block))
}

/**
 * Runs [action] once for [step] and caches its typed result [R] with the task, preserving generic
 * type arguments via [typeRef].
 */
public inline fun <reified R : Any> Task<*>.once(
    step: String,
    crossinline action: () -> R,
): R = once<R, RuntimeException>(step, typeRef<R>()) { action() }

/** Returns the [io.github.khopland.varde.extension.ClaimContext] bound to [C] for this task's batch. */
public inline fun <reified C : Any> Task<*>.context(): C = context(C::class.java)

/** Returns the [io.github.khopland.varde.extension.ClaimContext] bound to [C], or `null` if absent. */
public inline fun <reified C : Any> Task<*>.findContext(): C? = findContext(C::class.java).orElse(null)

/** Returns the decoded header for [key], or `null` if absent. */
public fun <V : Any> Task<*>.headerOrNull(key: HeaderKey<V>): V? = header(key).orElse(null)
