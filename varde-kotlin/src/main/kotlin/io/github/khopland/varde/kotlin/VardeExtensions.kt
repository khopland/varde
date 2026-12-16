package io.github.khopland.varde.kotlin

import io.github.khopland.varde.PushResult
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde

/** `varde.push(ORDERS, order.id, order)` without spelling out [TaskDraft]. */
fun <T : Any> Varde.push(topic: TopicRef<T>, identifier: String, payload: T?): PushResult =
    push(TaskDraft.of(topic, identifier, payload))

/** Pushes a payload-free task: `varde.push(NOTES, "note-1")`. */
fun <T : Any> Varde.push(topic: TopicRef<T>, identifier: String): PushResult =
    push(TaskDraft.of(topic, identifier, null))

/**
 * Pushes a task and configures the draft in the same expression:
 *
 * ```
 * varde.push(ORDERS, order.id, order) {
 *     dedupKey("order-${order.id}")
 *     delay(30.seconds)
 *     priority(5)
 *     header("trace-id", traceId)
 * }
 * ```
 */
fun <T : Any> Varde.push(
    topic: TopicRef<T>,
    identifier: String,
    payload: T?,
    block: TaskDraft.Builder<T>.() -> Unit,
): PushResult = push(TaskDraft.builder(topic, identifier).payload(payload).apply(block).build())

/** Pushes a task without a payload, configuring the draft. */
fun <T : Any> Varde.push(
    topic: TopicRef<T>,
    identifier: String,
    block: TaskDraft.Builder<T>.() -> Unit,
): PushResult = push(TaskDraft.builder(topic, identifier).apply(block).build())

/** Pushes one task per `(identifier, payload)` pair, in order. */
fun <T : Any> Varde.pushAll(topic: TopicRef<T>, drafts: List<Pair<String, T?>>): List<PushResult> =
    pushAll(drafts.map { (identifier, payload) -> TaskDraft.of(topic, identifier, payload) })

/** `task.payload` as a property; the Java method stays `payload()`. */
val <T : Any> Task<T>.payload: T? get() = payload()

/** `task.id` as a property. */
val <T : Any> Task<T>.id: Long get() = id()

/** `task.identifier` as a property. */
val <T : Any> Task<T>.identifier: String get() = identifier()

/** `task.topic` as a property. */
val <T : Any> Task<T>.topic: String get() = topic()

/**
 * The payload of a task that is known to have one, with a clear error instead of `payload()!!`.
 * Use [io.github.khopland.varde.Task.payload] when a null payload is meaningful.
 */
fun <T : Any> Task<T>.requirePayload(): T =
    payload() ?: error("Task ${identifier()} (${id()}) on topic '${topic()}' has no payload")
