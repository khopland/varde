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
 * order; a step that returns anything but [Decision.success] stops the task with that decision.
 *
 * ```
 * topic<Order>("orders") {
 *     pipeline {
 *         step("validate") { task, _ -> Decision.success() }
 *         step("charge") { task, _ -> Decision.success() }
 *         parallel {
 *             branch { step { _, _ -> Decision.success() } }
 *             branch { step { _, _ -> Decision.success() } }
 *         }
 *     }
 * }
 * ```
 */
@VardeDsl
class PipelineScope<T : Any> internal constructor(
    private val builder: Pipeline.FragmentBuilder<T>,
) {
    /** Runs [step] once per task still active in the batch. */
    fun step(step: (Task<T>, TaskSupplement) -> Decision) {
        builder.withEach(EachStep { task, supplement -> step(task, supplement) })
    }

    /** A [step] that [PipelineObserver]s and logs report as [name]. */
    fun step(name: String, step: (Task<T>, TaskSupplement) -> Decision) {
        builder.withEach(EachStep { task, supplement -> step(task, supplement) }.named(name))
    }

    /** Runs [step] once for the whole claimed batch, returning a decision per task id. */
    fun batch(step: (List<Task<T>>, BatchSupplement) -> Map<Long, Decision>) {
        builder.withBatch(BatchStep { tasks, supplement -> step(tasks, supplement) })
    }

    /** A [batch] step reported as [name]. */
    fun batch(name: String, step: (List<Task<T>>, BatchSupplement) -> Map<Long, Decision>) {
        builder.withBatch(BatchStep { tasks, supplement -> step(tasks, supplement) }.named(name))
    }

    /** Runs every branch concurrently over the same batch, then continues after the fork. */
    fun parallel(block: ParallelBranches<T>.() -> Unit) {
        val branches = ParallelBranches<T>().apply(block)
        require(branches.branches.isNotEmpty()) { "parallel { } must declare at least one branch" }
        builder.parallel { group ->
            branches.branches.forEach { branch -> group.branch(branch) }
        }
    }

    internal fun build(): Pipeline.Fragment<T> = builder.build()
}

/** Branches of a [PipelineScope.parallel] block. */
@VardeDsl
class ParallelBranches<T : Any> internal constructor() {
    internal val branches = mutableListOf<Consumer<Pipeline.FragmentBuilder<T>>>()

    /** Adds one branch of steps. */
    fun branch(block: PipelineScope<T>.() -> Unit) {
        branches += Consumer { fragment -> PipelineScope(fragment).block() }
    }
}
