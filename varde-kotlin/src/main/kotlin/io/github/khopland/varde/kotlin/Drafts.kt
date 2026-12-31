package io.github.khopland.varde.kotlin

import io.github.khopland.varde.HeaderKey
import io.github.khopland.varde.PushResult
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.Topic
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.TopicScope
import io.github.khopland.varde.TypeRef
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
 * Automatically stages onto the active [TopicScope] task when called inside a handler (returning `null`).
 */
public fun <T : Any> Varde.draft(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit,
): PushResult? = topic(topic).draft(identifier, payload, block)

/**
 * Configures and pushes a task draft on [topic] via this explicit-connection [Varde.Pusher].
 */
public fun <T : Any> Varde.Pusher.draft(
    topic: TopicRef<T>,
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit,
): PushResult = push(taskDraft(topic, identifier, payload, block))

/**
 * Configures and pushes a task draft via this [Topic] handle.
 *
 * Automatically stages onto the active [TopicScope] task when called inside a handler for the same
 * [Varde] instance (returning `null`).
 */
public fun <T : Any> Topic<T>.draft(
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit,
): PushResult? {
    val draft = TaskDraft.builderInternal(name(), payloadType(), identifier)
        .payload(payload)
        .apply(block)
        .build()
    val owner = TopicScope.currentOwner()
    val current = if (owner == null || owner === varde()) TopicScope.current() else null
    return if (current != null) {
        current.push(draft)
        null
    } else {
        varde().push(draft)
    }
}

/**
 * Configures and pushes a task draft via this explicit-connection [Topic.ConnectionPusher].
 */
public fun <T : Any> Topic.ConnectionPusher<T>.draft(
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit,
): PushResult {
    val built = draft(identifier, payload).build().toBuilder().apply(block).build()
    return pushDraft(draft(built.identifier(), built.payload()), built)
}

/**
 * Configures and stages a downstream task draft via this [Topic.TaskPusher].
 */
public fun <T : Any> Topic.TaskPusher<T>.draft(
    identifier: String,
    payload: T? = null,
    block: (@VardeDsl TaskDraft.Builder<T>).() -> Unit,
) {
    val built = draft(identifier, payload).build().toBuilder().apply(block).build()
    pushDraft(draft(built.identifier(), built.payload()), built)
}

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

private fun <T : Any, R> pushDraft(target: Topic.DraftBuilder<T, R>, draft: TaskDraft<T>): R {
    target.priority(draft.priority().toInt())
    val dedupKey = draft.dedupKey()
    val dedupWindow = draft.dedupWindow()
    if (dedupKey != null && dedupWindow != null) {
        target.dedupKey(dedupKey, dedupWindow)
    } else if (dedupKey != null) {
        target.dedupKey(dedupKey)
    }
    draft.delay()?.let { target.delay(it) }
    draft.runAt()?.let { target.runAt(it) }
    val quiet = draft.debounceQuietPeriod()
    val maxWait = draft.debounceMaxWait()
    if (quiet != null && maxWait != null) {
        target.debounce(quiet, maxWait)
    }
    draft.ttl()?.let { target.ttl(it) }
    if (draft.headers().isNotEmpty()) {
        target.headers(draft.headers())
    }
    if (draft.suspended()) {
        target.suspended(true, draft.suspendReason())
    }
    draft.batchId()?.let { target.batch(it) }
    draft.fairnessKey()?.let { target.fairnessKey(it) }
    val merge = draft.coalesceMerge()
    return if (merge != null) {
        target.coalesce(merge)
    } else {
        target.insertion(draft.insertion()).push()
    }
}

/**
 * Runs [action] once for [step] and caches its typed result [R] with the task, preserving generic
 * type arguments via [TypeRef]. Supports nullable result types (`R?`) as well as side-effect-only
 * `Unit` actions without requiring a `PayloadCodec<Unit>`.
 */
@Suppress("UNCHECKED_CAST")
public inline fun <reified R> Task<*>.once(
    step: String,
    crossinline action: () -> R,
): R {
    if (null !is R && R::class == Unit::class) {
        once<RuntimeException>(step) { action() }
        return Unit as R
    }
    val type: TypeRef<R> = object : TypeRef<R>() {}
    return once<R, RuntimeException>(step, type) { action() }
}

/** Returns the [io.github.khopland.varde.extension.ClaimContext] bound to [C] for this task's batch. */
public inline fun <reified C : Any> Task<*>.context(): C = context(C::class.java)

/** Returns the [io.github.khopland.varde.extension.ClaimContext] bound to [C], or `null` if absent. */
public inline fun <reified C : Any> Task<*>.findContext(): C? = findContext(C::class.java).orElse(null)

/** Returns the decoded header for [key], or `null` if absent. */
public fun <V : Any> Task<*>.headerOrNull(key: HeaderKey<V>): V? = header(key).orElse(null)

/**
 * Runs [block], in which every push gets the header [key], unless it sets that header itself. For where work comes in, such as
 * a web request. [TopicScope.callWithHeader] does the same, but Kotlin can't infer its type arguments.
 *
 * The header is there on this thread until [block] returns. Coroutines that it starts run later and don't get it, so set the header
 * on their drafts instead.
 */
public fun <V : Any, R> withHeader(key: HeaderKey<V>, value: V, block: () -> R): R =
    TopicScope.callWithHeader<V, R, Throwable>(key, value) { block() }
