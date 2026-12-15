package io.github.khopland.varde.kotlin

import io.github.khopland.varde.BatchHandler
import io.github.khopland.varde.Decision
import io.github.khopland.varde.Ordering
import io.github.khopland.varde.RetryPolicy
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskHandler
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.flow.Checkpoints
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.steps.Pipeline
import io.github.khopland.varde.spring.VardeConfigurer
import java.time.Duration

/** Marks a receiver as part of the Varde DSL, so nested blocks cannot leak into each other. */
@DslMarker
annotation class VardeDsl

/** Handler declarations inside [TaskDsl.topic]. */
@VardeDsl
class TaskScope<T : Any> internal constructor(
    private val topicName: String,
    private val flows: VardeFlows?,
) {
    internal var single: TaskHandler<T>? = null
    internal var batch: BatchHandler<T>? = null
    internal var pipeline: Pipeline.Fragment<T>? = null

    /** Handles one claimed task; the lambda may throw, exactly like [TaskHandler]. */
    fun handle(handler: (Task<T>) -> Decision) {
        requireEmpty()
        single = TaskHandler { handler(it) }
    }

    /** Handles a claimed batch together. */
    fun batch(handler: (List<Task<T>>) -> Map<Long, Decision>) {
        requireEmpty()
        batch = BatchHandler { handler(it) }
    }

    /**
     * Handles a task with a [Checkpoints] context, so retries resume after the last completed step.
     * Requires a [VardeFlows] instance: use `vardeTasks(flows) { }`, or the standalone
     * `varde(dataSource) { tasks { } }` block.
     */
    fun checkpointed(handler: (Task<T>, Checkpoints) -> Decision) {
        requireEmpty()
        val flowEngine = flows ?: throw IllegalStateException(
            "Topic '$topicName' uses checkpointed { }, which needs a VardeFlows instance; " +
                "use vardeTasks(flows) { } or varde(dataSource) { tasks { } }",
        )
        single = flowEngine.checkpointed { task, checkpoints -> handler(task, checkpoints) }
    }

    /** Handles a task through a multi-step [Pipeline]. */
    fun pipeline(block: PipelineScope<T>.() -> Unit) {
        requireEmpty()
        pipeline = PipelineScope(Pipeline.fragment<T>()).apply(block).build()
    }

    private fun requireEmpty() {
        check(single == null && batch == null && pipeline == null) {
            "Topic '$topicName' declares more than one handler; " +
                "use exactly one of handle, batch, checkpointed or pipeline"
        }
    }
}

/** Task/topic declarations, applied to a [Varde.Builder]. */
@VardeDsl
class TaskDsl internal constructor(private val flows: VardeFlows? = null) {
    internal val registrations = mutableListOf<Varde.TopicRegistration<*>>()
    private val names = mutableSetOf<String>()

    fun <T : Any> topic(
        ref: TopicRef<T>,
        options: TopicOptions = TopicOptions.defaults(),
        block: TaskScope<T>.() -> Unit,
    ) {
        if (!names.add(ref.name())) {
            throw IllegalArgumentException("Duplicate topic registration: '${ref.name()}'")
        }
        val scope = TaskScope<T>(ref.name(), flows).apply(block)
        val single = scope.single
        val batch = scope.batch
        val pipeline = scope.pipeline
        registrations += when {
            single != null -> Varde.TopicRegistration.of(ref, options, single)
            batch != null -> Varde.TopicRegistration.batch(ref, options, batch)
            pipeline != null -> Varde.TopicRegistration.pipeline(ref, options, pipeline)
            else -> throw IllegalArgumentException("Topic '${ref.name()}' declares no handler")
        }
    }

    inline fun <reified T : Any> topic(
        name: String,
        options: TopicOptions,
        noinline block: TaskScope<T>.() -> Unit,
    ) = topic(topicRef<T>(name), options, block)

    inline fun <reified T : Any> topic(
        name: String,
        ordering: Ordering? = null,
        concurrency: Int? = null,
        batchSize: Int? = null,
        pollInterval: Duration? = null,
        retryPolicy: RetryPolicy? = null,
        noinline block: TaskScope<T>.() -> Unit,
    ) = topic(
        topicRef<T>(name),
        topicOptions {
            ordering?.let { this.ordering = it }
            concurrency?.let { this.concurrency = it }
            batchSize?.let { this.batchSize = it }
            pollInterval?.let { this.pollInterval = it }
            retryPolicy?.let { this.retryPolicy = it }
        },
        block,
    )

    /** A non-owning producer-only topic: no local worker threads. */
    fun <T : Any> producerTopic(ref: TopicRef<T>) {
        if (!names.add(ref.name())) {
            throw IllegalArgumentException("Duplicate topic registration: '${ref.name()}'")
        }
        registrations += Varde.TopicRegistration.producerOnly(ref)
    }

    /** A non-owning producer-only topic, declared by name. */
    inline fun <reified T : Any> producerTopic(name: String) = producerTopic(topicRef<T>(name))
}

/**
 * Spring-facing entry point: a [VardeConfigurer] bean holding task/topic declarations.
 *
 * [flows] is only needed for [TaskScope.checkpointed].
 */
fun vardeTasks(flows: VardeFlows? = null, block: TaskDsl.() -> Unit): VardeConfigurer {
    val dsl = TaskDsl(flows).apply(block)
    return VardeConfigurer { builder -> dsl.applyTo(builder) }
}

internal fun TaskDsl.applyTo(builder: Varde.Builder) {
    registrations.forEach { builder.register(it) }
}

@Suppress("UNCHECKED_CAST")
private fun Varde.Builder.register(registration: Varde.TopicRegistration<*>) {
    topic(registration as Varde.TopicRegistration<Any>)
}
