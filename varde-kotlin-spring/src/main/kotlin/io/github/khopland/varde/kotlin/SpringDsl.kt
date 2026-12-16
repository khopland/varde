package io.github.khopland.varde.kotlin

import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.spring.FeedConfigurer
import io.github.khopland.varde.spring.RecurringConfigurer
import io.github.khopland.varde.spring.VardeConfigurer
import io.github.khopland.varde.spring.WorkflowConfigurer

/**
 * Spring-facing entry point: a [VardeConfigurer] bean holding task/topic declarations.
 *
 * [flows] is only needed for [TaskScope.checkpointed]; inject the `VardeFlows` bean into the
 * `@Bean` method — the configurer beans and the flows bean do not depend on each other, so there is
 * no cycle.
 */
fun vardeTasks(flows: VardeFlows? = null, block: TaskDsl.() -> Unit): VardeConfigurer {
    val dsl = TaskDsl(flows).apply(block)
    return VardeConfigurer { builder -> dsl.applyTo(builder) }
}

/** Spring-facing entry point: a [FeedConfigurer] bean holding feed declarations. */
fun vardeFeeds(block: FeedDslRoot.() -> Unit): FeedConfigurer {
    val root = FeedDslRoot().apply(block)
    return FeedConfigurer { builder -> root.applyTo(builder) }
}

/** Spring-facing entry point: a [WorkflowConfigurer] bean holding workflow declarations. */
fun vardeWorkflows(block: WorkflowDsl.() -> Unit): WorkflowConfigurer {
    val dsl = WorkflowDsl().apply(block)
    return WorkflowConfigurer { builder -> dsl.applyTo(builder) }
}

/** Spring-facing entry point: a [RecurringConfigurer] bean holding recurring schedule declarations. */
fun vardeRecurring(block: RecurringDsl.() -> Unit): RecurringConfigurer {
    val dsl = RecurringDsl().apply(block)
    return RecurringConfigurer { register -> dsl.schedules.forEach { register.accept(it) } }
}
