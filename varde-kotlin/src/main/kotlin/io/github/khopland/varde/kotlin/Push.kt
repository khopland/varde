@file:JvmName("VardePush")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.KeyTopicSpec
import io.github.khopland.varde.PushResult
import io.github.khopland.varde.Task
import io.github.khopland.varde.Topic
import io.github.khopland.varde.TopicSpec
import io.github.khopland.varde.Varde
import io.github.khopland.varde.extension.SpecResolver
import java.lang.reflect.ParameterizedType
import kotlin.reflect.KClass
import org.jetbrains.annotations.ApiStatus.Experimental

/**
 * Pushes [payload] as task [identifier] to the topic of [S]: `varde.push<OrdersHandler>("order-42", order)`. Inside a
 * handler, the push commits with the task that runs, as [Varde.push] does. Returns null there.
 *
 * @throws IllegalArgumentException if [payload] is not of the type of the topic's payloads
 */
@Experimental
public inline fun <reified S : TopicSpec<*>> Varde.push(identifier: String, payload: Any?): PushResult? =
    push(typedTopic(S::class.java, payload), identifier, payload)

/** Pushes task [identifier] to the key-only topic of [S]: `varde.push<RecalculateHandler>("customer-7")`. */
@Experimental
public inline fun <reified S : KeyTopicSpec> Varde.push(identifier: String): PushResult? =
    push(S::class.java, identifier)

/** Like [push], but replaces the task of the same identifier that waits, if there is one. */
@Experimental
public inline fun <reified S : TopicSpec<*>> Varde.replace(identifier: String, payload: Any?): PushResult? =
    replace(typedTopic(S::class.java, payload), identifier, payload)

/** Like [push], but does nothing if a task of the same identifier waits. */
@Experimental
public inline fun <reified S : TopicSpec<*>> Varde.coalesce(identifier: String, payload: Any?): PushResult? =
    coalesce(typedTopic(S::class.java, payload), identifier, payload)

/** Pushes [payload] as task [identifier] to [topic], whose type of payload the compiler checks. */
@Experimental
public fun <T : Any> Varde.push(topic: KClass<out TopicSpec<T>>, identifier: String, payload: T?): PushResult? =
    push(topic.java, identifier, payload)

/** A handle on the topic of [S], whose payloads are of type [T]: `varde.topic(Orders::class)`. */
@Experimental
public fun <T : Any> Varde.topic(topic: KClass<out TopicSpec<T>>): Topic<T> = topic(topic.java)

/** Pushes [payload] as task [identifier] to the topic of [S] when this task commits. */
@Experimental
public inline fun <reified S : TopicSpec<*>> Task<*>.push(identifier: String, payload: Any?) {
    push(typedTopic(S::class.java, payload), identifier, payload)
}

/** Pushes task [identifier] to the key-only topic of [S] when this task commits. */
@Experimental
public inline fun <reified S : KeyTopicSpec> Task<*>.push(identifier: String) {
    push(S::class.java, identifier)
}

/** Pushes [payload] to the topic of [S] with this task's identifier when it commits, so that it keeps its key. */
@Experimental
public inline fun <reified S : TopicSpec<*>> Task<*>.sameKey(payload: Any?) {
    sameKey(typedTopic(S::class.java, payload), payload)
}

/**
 * [spec] as a topic of `Any?` payloads, once [payload] has been checked against the topic's type, which the compiler
 * can't do for a topic named by a type argument alone.
 */
@PublishedApi
@Suppress("UNCHECKED_CAST")
internal fun typedTopic(spec: Class<*>, payload: Any?): Class<out TopicSpec<Any>> {
    val topic = spec as Class<out TopicSpec<Any>>
    if (payload != null) {
        val type = SpecResolver.resolveTopic(topic).payloadType().type()
        val raw = when (type) {
            is Class<*> -> type
            is ParameterizedType -> type.rawType as? Class<*>
            else -> null
        }
        require(raw == null || raw.isInstance(payload)) {
            "${spec.simpleName} takes payloads of type ${type.typeName}, not ${payload.javaClass.name}"
        }
    }
    return topic
}
