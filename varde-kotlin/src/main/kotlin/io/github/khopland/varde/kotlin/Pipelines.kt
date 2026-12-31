package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.TaskDraft
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicRef
import io.github.khopland.varde.Varde
import io.github.khopland.varde.extension.ClaimContext
import io.github.khopland.varde.extension.ClaimContextRegistration
import io.github.khopland.varde.extension.ClaimSender
import io.github.khopland.varde.pipeline.Pipeline
import io.github.khopland.varde.pipeline.PipelineHandler
import java.sql.Connection
import java.util.function.Consumer
import kotlin.reflect.KClass
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking

/**
 * Builds a [PipelineHandler] bound to [topic] with optional [TopicOptions] and pipeline steps.
 *
 * Requires `varde-pipeline` on the classpath.
 */
public fun <T : Any> pipeline(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: TopicPipelineDsl<T>.() -> Unit,
): PipelineHandler<T> = Pipeline.forTopic(topic)
    .configure { it.options() }
    .also { TopicPipelineDsl(it).block() }
    .build()

/**
 * Builds a standalone [Pipeline] for use inside a [PipelineHandler] subclass or direct unit tests.
 *
 * Requires `varde-pipeline` on the classpath.
 */
public fun <T : Any> pipeline(block: PipelineDsl<T>.() -> Unit): Pipeline<T> =
    Pipeline.builder<T>().also { PipelineDsl(it).block() }.build()

/** Registers a Kotlin DSL [PipelineHandler] for [topic] on this [Varde.Builder]. */
public fun <T : Any> Varde.Builder.pipeline(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: TopicPipelineDsl<T>.() -> Unit,
): Varde.Builder = handler(io.github.khopland.varde.kotlin.pipeline(topic, options, block))

/** Registers a Kotlin DSL [PipelineHandler] for [topic] before [Varde.start]. */
public fun <T : Any> Varde.registerPipeline(
    topic: TopicRef<T>,
    options: (@VardeDsl TopicOptions.Builder).() -> Unit = {},
    block: TopicPipelineDsl<T>.() -> Unit,
) {
    register(pipeline(topic, options, block))
}

/** Creates a typed [Pipeline.Context.Key] for [C] under [name]. */
public inline fun <reified C : Any> contextKey(name: String): Pipeline.Context.Key<C> =
    Pipeline.Context.Key.of(name, C::class.java)

/** Registers [value] in this batch context under [C]. */
public inline fun <reified C : Any> Pipeline.Context.register(value: C) {
    register(C::class.java, value)
}

/** Registers [value] for [task] in this batch context under [C]. */
public inline fun <reified C : Any> Pipeline.Context.register(task: Task<*>, value: C) {
    register(task, C::class.java, value)
}

/** Returns the batch-wide value or [ClaimContext] registered under [C], throwing if absent. */
public inline fun <reified C : Any> Pipeline.Context.require(): C = require(C::class.java)

/** Returns the per-task value registered for [task] under [C], throwing if absent. */
public inline fun <reified C : Any> Pipeline.Context.require(task: Task<*>): C = require(task, C::class.java)

/** Returns the batch-wide value or [ClaimContext] registered under [C], or `null` if absent. */
public inline fun <reified C : Any> Pipeline.Context.probe(): C? = probe(C::class.java).orElse(null)

/** Returns the per-task value registered for [task] under [C], or `null` if absent. */
public inline fun <reified C : Any> Pipeline.Context.probe(task: Task<*>): C? =
    probe(task, C::class.java).orElse(null)

/**
 * Common Kotlin DSL receiver for declaring sequential and parallel [Pipeline] steps.
 */
@VardeDsl
public open class PipelineStepDsl<T : Any> internal constructor(
    @PublishedApi internal open val steps: Pipeline.StepBuilder<T, *>,
) {

    /** Adds a per-task step returning a [Decision]. */
    public fun withEach(
        name: String? = null,
        step: (Task<T>, Pipeline.Context) -> Decision,
    ) {
        if (name == null) {
            steps.withEach(step)
        } else {
            steps.withEach(name, step)
        }
    }

    /** Adds a void per-task step that continues unless it throws. */
    public fun doEach(
        name: String? = null,
        action: (Task<T>, Pipeline.Context) -> Unit,
    ) {
        if (name == null) {
            steps.doEach(action)
        } else {
            steps.doEach(name, action)
        }
    }

    /** Adds a concurrent per-task step returning a [Decision]. */
    public fun withEachConcurrent(
        name: String? = null,
        maxConcurrency: Int? = null,
        step: (Task<T>, Pipeline.Context) -> Decision,
    ) {
        when {
            name == null && maxConcurrency == null -> steps.withEachConcurrent(step)
            name != null && maxConcurrency == null -> steps.withEachConcurrent(name, step)
            name == null && maxConcurrency != null -> steps.withEachConcurrent(maxConcurrency, step)
            else -> steps.withEachConcurrent(name!!, maxConcurrency!!, step)
        }
    }

    /** Adds a concurrent void per-task step. */
    public fun doEachConcurrent(
        name: String? = null,
        maxConcurrency: Int? = null,
        action: (Task<T>, Pipeline.Context) -> Unit,
    ) {
        when {
            name == null && maxConcurrency == null -> steps.doEachConcurrent(action)
            name != null && maxConcurrency == null -> steps.doEachConcurrent(name, action)
            name == null && maxConcurrency != null -> steps.doEachConcurrent(maxConcurrency, action)
            else -> steps.doEachConcurrent(name!!, maxConcurrency!!, action)
        }
    }

    /** Adds a batch-wide step returning decisions for tasks that should stop. */
    public fun with(
        name: String? = null,
        step: (List<Task<T>>, Pipeline.Context) -> Map<Long, Decision>,
    ) {
        if (name == null) {
            steps.with(step)
        } else {
            steps.with(name, step)
        }
    }

    /** Adds a batch-wide prefetch or preparation step. */
    public fun prefetch(
        name: String? = null,
        action: (List<Task<T>>, Pipeline.Context) -> Unit,
    ) {
        if (name == null) {
            steps.prefetch(action)
        } else {
            steps.prefetch(name, action)
        }
    }

    /**
     * Like [prefetch], for `suspend` functions. As in [suspendHandler], the coroutine stays on the thread of the step, which
     * waits for it, and is cancelled when that is interrupted. Use `async` in it to load several things at once.
     */
    public fun suspendPrefetch(
        name: String? = null,
        action: suspend CoroutineScope.(List<Task<T>>, Pipeline.Context) -> Unit,
    ): Unit = prefetch(name) { tasks, ctx -> runBlocking { action(tasks, ctx) } }

    /** Like [with], for `suspend` functions. The coroutine runs as in [suspendPrefetch]. */
    public fun suspendWith(
        name: String? = null,
        step: suspend CoroutineScope.(List<Task<T>>, Pipeline.Context) -> Map<Long, Decision>,
    ): Unit = with(name) { tasks, ctx -> runBlocking { step(tasks, ctx) } }

    /** Like [withEach], for `suspend` functions: one task after the other. The coroutine runs as in [suspendPrefetch]. */
    public fun suspendWithEach(
        name: String? = null,
        step: suspend CoroutineScope.(Task<T>, Pipeline.Context) -> Decision,
    ): Unit = withEach(name) { task, ctx -> runBlocking { step(task, ctx) } }

    /** Like [doEach], for `suspend` functions: one task after the other. The coroutine runs as in [suspendPrefetch]. */
    public fun suspendDoEach(
        name: String? = null,
        action: suspend CoroutineScope.(Task<T>, Pipeline.Context) -> Unit,
    ): Unit = doEach(name) { task, ctx -> runBlocking { action(task, ctx) } }

    /** Runs two or more branches concurrently over the active batch. */
    public fun parallel(vararg branches: PipelineStepDsl<T>.() -> Unit) {
        steps.parallel(branches.map { declare ->
            Consumer<Pipeline.Branch<T>> { branch -> PipelineStepDsl(branch).declare() }
        })
    }

    /** Runs parallel branches declared with [ParallelBranches.branch] concurrently over the active batch. */
    public fun parallel(block: ParallelBranches<T>.() -> Unit) {
        steps.parallel(ParallelBranches<T>().apply(block).branches)
    }

    /** Queues a message on [sender] for each task that succeeds at the end of the batch. */
    public fun <M : Any> sendAtEnd(
        sender: KClass<out ClaimSender<M>>,
        name: String? = null,
        message: (Task<T>, Pipeline.Context) -> M?,
    ) {
        if (name == null) {
            steps.sendAtEnd(sender.java, message)
        } else {
            steps.sendAtEnd(name, sender.java, message)
        }
    }

    /** Deduplicates active tasks in the batch by [Task.identifier]. */
    public fun deduplicate(name: String? = null) {
        if (name == null) {
            steps.deduplicate()
        } else {
            steps.deduplicate(name)
        }
    }

    /** Deduplicates active tasks in the batch by a derived key. */
    public fun deduplicateBy(
        name: String? = null,
        key: (Task<T>, Pipeline.Context) -> Any?,
    ) {
        if (name == null) {
            steps.deduplicateBy(key)
        } else {
            steps.deduplicateBy(name, key)
        }
    }

    /** Filters out active tasks matching [predicate]. */
    public fun skipIf(
        name: String? = null,
        reason: String? = null,
        predicate: (Task<T>, Pipeline.Context) -> Boolean,
    ) {
        when {
            name == null && reason == null -> steps.skipIf(predicate)
            name != null && reason == null -> steps.skipIf(name, predicate)
            name == null && reason != null -> steps.skipIf(reason, reason, predicate)
            else -> steps.skipIf(name!!, reason!!, predicate)
        }
    }

    /** Stages a downstream key-only task on [topic] reusing each active task's identifier. */
    public fun sameKey(topic: TopicRef<Void>, name: String? = null) {
        if (name == null) {
            steps.sameKey(topic)
        } else {
            steps.sameKey(name, topic)
        }
    }

    /** Stages a downstream task on [topic] reusing each active task's identifier. */
    public fun <C : Any> sameKey(
        topic: TopicRef<C>,
        name: String? = null,
        payload: (Task<T>, Pipeline.Context) -> C?,
    ) {
        if (name == null) {
            steps.sameKey(topic, payload)
        } else {
            steps.sameKey(name, topic, payload)
        }
    }

    /** Stages a downstream [TaskDraft] for each active task. */
    public fun <C : Any> push(
        name: String? = null,
        draft: (Task<T>, Pipeline.Context) -> TaskDraft<C>?,
    ) {
        if (name == null) {
            steps.push(draft)
        } else {
            steps.push(name, draft)
        }
    }

    /** Registers per-task JDBC work inside Varde's completion transaction. */
    public fun onCommit(
        name: String? = null,
        step: (Connection, Task<T>, Pipeline.Context) -> Unit,
    ) {
        if (name == null) {
            steps.onCommit(step)
        } else {
            steps.onCommit(name, step)
        }
    }

    /** Registers batch-level JDBC work inside Varde's completion transaction. */
    public fun onCommitBatch(
        name: String? = null,
        step: (Connection, List<Task<T>>, Pipeline.Context) -> Unit,
    ) {
        if (name == null) {
            steps.onCommitBatch(step)
        } else {
            steps.onCommitBatch(name, step)
        }
    }

    /** Declares that this pipeline requires a [ClaimContext] bound to [C]. */
    public inline fun <reified C : Any> requireContext() {
        steps.requireContext(C::class.java)
    }
}

/** Collector for branches inside [PipelineStepDsl.parallel]. */
@VardeDsl
public class ParallelBranches<T : Any> internal constructor() {
    internal val branches: MutableList<Consumer<Pipeline.Branch<T>>> = mutableListOf()

    /** Declares a branch that runs concurrently with sibling branches. */
    public fun branch(block: PipelineStepDsl<T>.() -> Unit) {
        branches += Consumer { branch -> PipelineStepDsl(branch).block() }
    }
}

/** Kotlin DSL receiver for [pipeline] without a bound topic. */
@VardeDsl
public class PipelineDsl<T : Any> internal constructor(
    @PublishedApi internal val pipelineBuilder: Pipeline.Builder<T>,
) : PipelineStepDsl<T>(pipelineBuilder) {

    /** Sets the default per-batch concurrency cap for concurrent per-task steps. */
    public fun stepConcurrency(maxConcurrency: Int) {
        pipelineBuilder.stepConcurrency(maxConcurrency)
    }

    /** Registers a pipeline-local [ClaimContextRegistration]. */
    public fun context(registration: ClaimContextRegistration<*>) {
        pipelineBuilder.context(registration)
    }

    /** Registers a pipeline-local [ClaimContext] under [C]. */
    public inline fun <reified C : ClaimContext> context(
        crossinline factory: (String, List<Task<*>>) -> C,
    ) {
        pipelineBuilder.context(C::class.java) { topic, tasks -> factory(topic, tasks) }
    }
}

/** Kotlin DSL receiver for [pipeline] bound to a [TopicRef]. */
@VardeDsl
public class TopicPipelineDsl<T : Any> internal constructor(
    @PublishedApi internal val topicBuilder: Pipeline.TopicBuilder<T>,
) : PipelineStepDsl<T>(topicBuilder) {

    /** Customizes this topic's [TopicOptions]. */
    public fun options(block: (@VardeDsl TopicOptions.Builder).() -> Unit) {
        topicBuilder.configure { it.block() }
    }

    /** Sets the default per-batch concurrency cap for concurrent per-task steps. */
    public fun stepConcurrency(maxConcurrency: Int) {
        topicBuilder.stepConcurrency(maxConcurrency)
    }

    /** Registers a pipeline-local [ClaimContextRegistration]. */
    public fun context(registration: ClaimContextRegistration<*>) {
        topicBuilder.context(registration)
    }

    /** Registers a pipeline-local [ClaimContext] under [C]. */
    public inline fun <reified C : ClaimContext> context(
        crossinline factory: (String, List<Task<*>>) -> C,
    ) {
        topicBuilder.context(C::class.java) { topic, tasks -> factory(topic, tasks) }
    }
}
