@file:JvmName("VardePipelines")

package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Pipeline
import io.github.khopland.varde.PipelineHandler
import io.github.khopland.varde.Task
import io.github.khopland.varde.TopicOptions
import io.github.khopland.varde.TopicSpec
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.reflect.KClass
import org.jetbrains.annotations.ApiStatus.Experimental

/**
 * A [Pipeline] for [topic]:
 *
 * ```
 * val invoices = pipeline(Invoices::class) {
 *     configure { batchSize(100) }
 *     skipIf("paid") { task, _ -> ledger.isPaid(task.identifier()) }
 *     step("charge") { task, _ -> payments.charge(task.payload()!!); Decision.success() }
 *     suspendStep("notify", concurrency = 8) { task, _ -> mail.send(task.payload()!!); Decision.success() }
 * }
 * ```
 *
 * [PipelineScope.java] gives the Java builder, for what this one lacks.
 */
@Experimental
public fun <T : Any> pipeline(topic: KClass<out TopicSpec<T>>, steps: PipelineScope<T>.() -> Unit): PipelineHandler<T> {
    val builder = Pipeline.forTopic(topic.java)
    PipelineScope(builder).steps()
    return builder.build()
}

/** The steps of a [pipeline], in the order they run. */
@Experimental
@VardeDsl
public class PipelineScope<T : Any> internal constructor(private val builder: Pipeline.TopicBuilder<T>) {

    /** Sets the topic's options, starting from the defaults. */
    public fun configure(options: TopicOptions.Builder.() -> Unit) {
        builder.configure { it.options() }
    }

    /** A step for each task, which decides what becomes of it, as [Pipeline.StepBuilder.withEach] does. */
    public fun step(name: String, step: (Task<T>, Pipeline.Context) -> Decision) {
        builder.withEach(name) { task, ctx -> step(task, ctx) }
    }

    /** A step for each task that only does something; a task goes on unless it throws. */
    public fun each(name: String, action: (Task<T>, Pipeline.Context) -> Unit) {
        builder.doEach(name) { task, ctx -> action(task, ctx) }
    }

    /**
     * A step for each task whose code suspends. With [concurrency] above 1, up to that many tasks of a batch run it at the
     * same time, each on a virtual thread of its own.
     */
    public fun suspendStep(
        name: String,
        concurrency: Int = 1,
        context: CoroutineContext = EmptyCoroutineContext,
        step: suspend (Task<T>, Pipeline.Context) -> Decision,
    ) {
        val blocking = Pipeline.TaskStep<T> { task, ctx -> runSuspending(context) { step(task, ctx) } }
        if (concurrency > 1) builder.withEachConcurrent(name, concurrency, blocking) else builder.withEach(name, blocking)
    }

    /** Drops the tasks for which [predicate] is true, as filtered, before the steps after it. */
    public fun skipIf(name: String, predicate: (Task<T>, Pipeline.Context) -> Boolean) {
        builder.skipIf(name) { task, ctx -> predicate(task, ctx) }
    }

    /** Drops the tasks of a batch whose identifier an earlier task of the batch has. */
    public fun deduplicate() {
        builder.deduplicate()
    }

    /** The Java builder, for what this one lacks: `java { prefetch("load") { tasks, ctx -> ... } }`. */
    public fun java(steps: Pipeline.TopicBuilder<T>.() -> Unit) {
        builder.steps()
    }
}
