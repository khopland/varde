package io.github.khopland.varde.kotlin

import io.github.khopland.varde.BatchHandler
import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskHandler
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.flow.Checkpoints
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.steps.Pipeline

/** Marks a receiver as part of the Varde DSL, so nested blocks cannot leak into each other. */
@DslMarker
annotation class VardeDsl

/**
 * Handler declarations inside [TaskDsl.topic].
 *
 * Each handler is a lambda that may return a [Decision], or nothing at all. Returning normally is
 * success; a returned decision wins; anything else is a declaration bug and fails with a message.
 */
@VardeDsl
class TaskScope<T : Any> internal constructor(
    private val topicName: String,
    private val flows: VardeFlows?,
) {
    internal var single: TaskHandler<T>? = null
    internal var batch: BatchHandler<T>? = null
    internal var pipeline: Pipeline.Fragment<T>? = null

    /**
     * Handles one claimed task. Returning normally is success; return a [Decision] to retry,
     * dead-letter, filter or defer. A thrown exception follows the topic's retry policy.
     *
     * ```
     * handle { task -> orders.markPaid(task.requirePayload().id) }
     * handle { task -> if (ok) Decision.success() else Decision.retry(cause) }
     * ```
     */
    fun handle(handler: (Task<T>) -> Any?) {
        requireEmpty()
        single = TaskHandler { handler(it).toDecision("handle on topic '$topicName'") }
    }

    /**
     * Handles a claimed batch together. Return a `Map<Long, Decision>` to decide per task, or
     * nothing for "all succeeded".
     *
     * ```
     * batch { tasks -> tasks.allSucceeded() }
     * batch { tasks -> tasks.decidedBy { decide(it) } }
     * ```
     */
    fun batch(handler: (List<Task<T>>) -> Any?) {
        requireEmpty()
        batch = BatchHandler { tasks ->
            handler(tasks).toBatchDecisions(tasks, "batch on topic '$topicName'")
        }
    }

    /**
     * Handles a task with a [Checkpoints] context, so retries resume after the last completed step.
     * Requires a [VardeFlows] instance: use `vardeTasks(flows) { }`, or the standalone
     * `varde(dataSource) { tasks { } }` block.
     */
    fun checkpointed(handler: (Task<T>, Checkpoints) -> Any?) {
        requireEmpty()
        val flowEngine = flows ?: throw IllegalStateException(
            "Topic '$topicName' uses checkpointed { }, which needs a VardeFlows instance; " +
                "use vardeTasks(flows) { } or varde(dataSource) { tasks { } }",
        )
        single = flowEngine.checkpointed { task, checkpoints ->
            handler(task, checkpoints).toDecision("checkpointed handler on topic '$topicName'")
        }
    }

    /** Handles a task through a multi-step [Pipeline]. */
    fun pipeline(block: PipelineScope<T>.() -> Unit) {
        requireEmpty()
        pipeline = PipelineScope(Pipeline.fragment<T>(), topicName).apply(block).build()
    }

    private fun requireEmpty() {
        check(single == null && batch == null && pipeline == null) {
            "Topic '$topicName' declares more than one handler; " +
                "use exactly one of handle, batch, checkpointed or pipeline"
        }
    }
}

/**
 * Task/topic declarations, applied to a [Varde.Builder].
 *
 * Declare the typed handle once and register it, so producers and workers cannot drift apart:
 *
 * ```
 * val Orders = Topic<Order>("orders")
 *
 * vardeTasks {
 *     topic(Orders) {
 *         handle { task -> charge(task.requirePayload()) }
 *     }
 * }
 * ```
 */
@VardeDsl
class TaskDsl(private val flows: VardeFlows? = null) {
    internal val registrations = mutableListOf<Varde.TopicRegistration<*>>()
    private val names = mutableSetOf<String>()

    /** Registers [ref] with [options] and a handler; returns the same handle for chaining. */
    fun <T : Any> topic(
        ref: TopicRef<T>,
        options: TopicOptions = TopicOptions.defaults(),
        block: TaskScope<T>.() -> Unit,
    ): TopicRef<T> {
        if (!names.add(ref.name())) {
            throw IllegalArgumentException("Duplicate topic registration: '${ref.name()}'")
        }
        val scope = TaskScope<T>(ref.name, flows).apply(block)
        val single = scope.single
        val batch = scope.batch
        val pipeline = scope.pipeline
        registrations += when {
            single != null -> Varde.TopicRegistration.of(ref, options, single)
            batch != null -> Varde.TopicRegistration.batch(ref, options, batch)
            pipeline != null -> Varde.TopicRegistration.pipeline(ref, options, pipeline)
            else -> throw IllegalArgumentException("Topic '${ref.name()}' declares no handler")
        }
        return ref
    }

    /** Registers a topic declared by name; prefer the [Topic] handle form to avoid repeating the name. */
    inline fun <reified T : Any> topic(
        name: String,
        options: TopicOptions = TopicOptions.defaults(),
        noinline block: TaskScope<T>.() -> Unit,
    ): TopicRef<T> = topic(topicRef<T>(name), options, block)

    /** A non-owning producer-only topic: no local worker threads. */
    fun <T : Any> producerTopic(ref: TopicRef<T>): TopicRef<T> {
        if (!names.add(ref.name())) {
            throw IllegalArgumentException("Duplicate topic registration: '${ref.name()}'")
        }
        registrations += Varde.TopicRegistration.producerOnly(ref)
        return ref
    }

    /** A non-owning producer-only topic, declared by name. */
    inline fun <reified T : Any> producerTopic(name: String): TopicRef<T> = producerTopic(topicRef<T>(name))
}

/** Applies every declaration to [builder]. */
fun TaskDsl.applyTo(builder: Varde.Builder) {
    registrations.forEach { builder.register(it) }
}

@Suppress("UNCHECKED_CAST")
private fun Varde.Builder.register(registration: Varde.TopicRegistration<*>) {
    topic(registration as Varde.TopicRegistration<Any>)
}
