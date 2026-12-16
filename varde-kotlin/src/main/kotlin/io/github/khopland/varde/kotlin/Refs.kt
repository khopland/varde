@file:OptIn(ExperimentalStdlibApi::class)

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.TypeRef
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.flow.SignalRef
import io.github.khopland.varde.flow.WorkflowRef
import kotlin.ExperimentalStdlibApi
import kotlin.reflect.jvm.javaType
import kotlin.reflect.typeOf

/**
 * Captures [T], including generic types such as `List<OrderId>`, as the engine's [TypeRef].
 *
 * `Unit` maps to [Void], because a payload-free topic is registered with the built-in void codec
 * rather than a `kotlin.Unit` codec that does not exist.
 */
@Suppress("UNCHECKED_CAST")
inline fun <reified T : Any> typeRef(): TypeRef<T> =
    if (T::class == Unit::class) TypeRef.of(Void::class.java) as TypeRef<T>
    else TypeRef.ofType(typeOf<T>().javaType) as TypeRef<T>

/**
 * The typed handle for a topic: declare it once, then use the same value to register the topic, push
 * to it, route feed entries into it and schedule it.
 *
 * ```
 * val Orders: Topic<Order> = Topic("orders")
 *
 * vardeTasks { topic(Orders) { handle { task -> charge(task.requirePayload()) } } }
 * varde.push(Orders, order.id, order)
 * ```
 */
typealias Topic<T> = TopicRef<T>

/** Declares a typed [Topic] handle: `val Orders = Topic<Order>("orders")`. */
inline fun <reified T : Any> Topic(name: String): Topic<T> = topicRef(name)

/** A typed topic, without spelling out `TypeRef.of(...)`. */
inline fun <reified T : Any> topicRef(name: String): TopicRef<T> = TopicRef.of(name, typeRef<T>())

/** Alias for [topicRef], for producer-side declarations. */
inline fun <reified T : Any> topic(name: String): TopicRef<T> = topicRef(name)

/** A typed workflow reference, keeping both input and output generics. */
inline fun <reified I : Any, reified O : Any> workflowRef(name: String): WorkflowRef<I, O> =
    WorkflowRef.of(name, typeRef<I>(), typeRef<O>())

/** A typed signal reference. */
inline fun <reified S : Any> signalRef(name: String): SignalRef<S> = SignalRef.of(name, typeRef<S>())

/** `ref.name` instead of the record accessor `ref.name()`. */
val TopicRef<*>.name: String get() = name()

/** The payload type a topic was declared with. */
val <T : Any> TopicRef<T>.payloadType: TypeRef<T> get() = payloadType()
