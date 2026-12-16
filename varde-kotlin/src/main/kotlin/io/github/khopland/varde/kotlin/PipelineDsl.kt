package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.Task
import io.github.khopland.varde.steps.BatchStep
import io.github.khopland.varde.steps.BatchSupplement
import io.github.khopland.varde.steps.EachStep
import io.github.khopland.varde.steps.Pipeline
import io.github.khopland.varde.steps.TaskSupplement
import java.util.function.Consumer

/**
 * Multi-step task handling inside a topic, backed by [Pipeline]. Each task runs through the steps in
 * order; a step that returns a [Decision] other than success stops the task with that decision.
 *
 * ```
 * topic<Order>("orders") {
 *     pipeline {
 *         step("validate") { task, _ -> validate(task.requirePayload()) }
 *         step("charge") { task, _ ->
 *             if (paid(task.requirePayload())) Decision.success() else Decision.retry(cause)
 *         }
 *         parallel {
 *             branch { step { _, _ -> reserve() } }
 *             branch { step { _, _ -> notifyCustomer() } }
 *         }
 *     }
 * }
 * ```
 */
@VardeDsl
class PipelineScope<T : Any> internal constructor(
    private val builder: Pipeline.FragmentBuilder<T>,
    private val topicName: String,
) {
    /** Runs [step] once per task still active in the batch; returning normally continues. */
    fun step(step: (Task<T>, TaskSupplement) -> Any?) {
        builder.withEach(EachStep { task, supplement ->
            step(task, supplement).toDecision("step on topic '$topicName'")
        })
    }

    /** A [step] that [PipelineObserver]s and logs report as [name]. */
    fun step(name: String, step: (Task<T>, TaskSupplement) -> Any?) {
        builder.withEach(
            EachStep { task, supplement -> step(task, supplement).toDecision("step '$name' on topic '$topicName'") }
                .named(name),
        )
    }

    /** Runs [step] once for the whole claimed batch; returning normally succeeds for every task. */
    fun batch(step: (List<Task<T>>, BatchSupplement) -> Any?) {
        builder.withBatch(BatchStep { tasks, supplement ->
            step(tasks, supplement).toBatchDecisions(tasks, "batch step on topic '$topicName'")
        })
    }

    /** A [batch] step reported as [name]. */
    fun batch(name: String, step: (List<Task<T>>, BatchSupplement) -> Any?) {
        builder.withBatch(
            BatchStep { tasks, supplement ->
                step(tasks, supplement).toBatchDecisions(tasks, "batch step '$name' on topic '$topicName'")
            }.named(name),
        )
    }

    /** Runs every branch concurrently over the same batch, then continues after the fork. */
    fun parallel(block: ParallelBranches<T>.() -> Unit) {
        val branches = ParallelBranches<T>(topicName).apply(block)
        require(branches.branches.isNotEmpty()) { "parallel { } must declare at least one branch" }
        builder.parallel { group ->
            branches.branches.forEach { branch -> group.branch(branch) }
        }
    }

    internal fun build(): Pipeline.Fragment<T> = builder.build()
}

/** Branches of a [PipelineScope.parallel] block. */
@VardeDsl
class ParallelBranches<T : Any> internal constructor(private val topicName: String) {
    internal val branches = mutableListOf<Consumer<Pipeline.FragmentBuilder<T>>>()

    /** Adds one branch of steps. */
    fun branch(block: PipelineScope<T>.() -> Unit) {
        branches += Consumer { fragment -> PipelineScope(fragment, topicName).block() }
    }
}
