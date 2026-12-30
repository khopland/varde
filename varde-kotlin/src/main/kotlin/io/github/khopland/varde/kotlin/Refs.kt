package io.github.khopland.varde.kotlin

import io.github.khopland.varde.SignalRef
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.TypeRef

/**
 * Captures [T] as a runtime [TypeRef], preserving generic type arguments such as `List<Item>`.
 *
 * Uses an anonymous subclass of [TypeRef] so no `kotlin-reflect` dependency is required.
 */
public inline fun <reified T : Any> typeRef(): TypeRef<T> = object : TypeRef<T>() {}

/**
 * Creates a typed [TopicRef] for [name] capturing [T], including generic type arguments
 * such as `topicRef<List<OrderItem>>("order-items")`.
 */
public inline fun <reified T : Any> topicRef(name: String): TopicRef<T> =
    TopicRef.of(name, typeRef<T>())

/** Creates a payload-less key-only [TopicRef] for [name]. */
public fun keyTopicRef(name: String): TopicRef<Void> =
    TopicRef.keyOnly(name)

/**
 * Creates a typed [SignalRef] on [topic] for [name] capturing [S], including generic type arguments.
 */
public inline fun <reified S : Any> signalRef(topic: TopicRef<*>, name: String): SignalRef<S> =
    SignalRef.of(topic, name, typeRef<S>())

/** Creates a value-less [SignalRef] on [topic] for [name]. */
@JvmName("keySignalRef")
public fun signalRef(topic: TopicRef<*>, name: String): SignalRef<Void> =
    SignalRef.keyOnly(topic, name)

/**
 * Creates a typed [SignalRef] on this topic for [name] capturing [S], including generic type arguments.
 */
public inline fun <reified S : Any> TopicRef<*>.signal(name: String): SignalRef<S> =
    SignalRef.of(this, name, typeRef<S>())

/** Creates a value-less [SignalRef] on this topic for [name]. */
@JvmName("keySignal")
public fun TopicRef<*>.signal(name: String): SignalRef<Void> =
    SignalRef.keyOnly(this, name)
