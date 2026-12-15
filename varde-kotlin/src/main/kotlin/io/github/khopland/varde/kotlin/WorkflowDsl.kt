package io.github.khopland.varde.kotlin

import io.github.khopland.varde.flow.Flow
import io.github.khopland.varde.flow.VardeFlows
import io.github.khopland.varde.flow.Workflow
import io.github.khopland.varde.flow.WorkflowOptions
import io.github.khopland.varde.flow.WorkflowRef
import io.github.khopland.varde.flow.WorkflowRegistration
import io.github.khopland.varde.spring.WorkflowConfigurer
import kotlin.jvm.JvmName

/** Workflow declarations, applied to a [VardeFlows.Builder]. */
@VardeDsl
class WorkflowDsl {
    internal val registrations = mutableListOf<WorkflowRegistration<*, *>>()
    private val names = mutableSetOf<String>()

    fun <I : Any, O : Any> workflow(
        ref: WorkflowRef<I, O>,
        options: WorkflowOptions = WorkflowOptions.defaults(),
        block: (Flow, I) -> O?,
    ) {
        register(ref, options) { flow, input -> block(flow, input) }
    }

    inline fun <reified I : Any, reified O : Any> workflow(
        name: String,
        options: WorkflowOptions = WorkflowOptions.defaults(),
        noinline block: (Flow, I) -> O?,
    ) {
        workflow(workflowRef<I, O>(name), options, block)
    }

    /** A workflow with no result; avoids spelling out `Void` and returning `null`. */
    @JvmName("workflowVoid")
    fun <I : Any> workflow(
        ref: WorkflowRef<I, Void>,
        options: WorkflowOptions = WorkflowOptions.defaults(),
        block: (Flow, I) -> Unit,
    ) {
        register(ref, options) { flow, input ->
            block(flow, input)
            null
        }
    }

    /** A workflow with no result, declared by name. */
    @JvmName("workflowVoidByName")
    inline fun <reified I : Any> workflow(
        name: String,
        options: WorkflowOptions = WorkflowOptions.defaults(),
        noinline block: (Flow, I) -> Unit,
    ) {
        workflow(workflowRef<I, Void>(name), options, block)
    }

    private fun <I : Any, O : Any> register(
        ref: WorkflowRef<I, O>,
        options: WorkflowOptions,
        block: (Flow, I) -> O?,
    ) {
        if (!names.add(ref.name())) {
            throw IllegalArgumentException("Duplicate workflow registration: '${ref.name()}'")
        }
        registrations += WorkflowRegistration.of(ref, options, Workflow { flow, input -> block(flow, input) })
    }
}

/** Spring-facing entry point: a [WorkflowConfigurer] bean holding workflow declarations. */
fun vardeWorkflows(block: WorkflowDsl.() -> Unit): WorkflowConfigurer {
    val dsl = WorkflowDsl().apply(block)
    return WorkflowConfigurer { builder -> dsl.applyTo(builder) }
}

internal fun WorkflowDsl.applyTo(builder: VardeFlows.Builder) {
    registrations.forEach { builder.register(it) }
}

@Suppress("UNCHECKED_CAST")
private fun VardeFlows.Builder.register(registration: WorkflowRegistration<*, *>) {
    registration(registration as WorkflowRegistration<Any, Any>)
}
