package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Defines the steps of a workflow. Implement it, or use {@link Workflow#forSpec(Class)}. */
@Experimental
@FunctionalInterface
public interface WorkflowHandler<I, O> extends WorkflowSpec<I, O> {

    /** Called once, when the workflow is registered. */
    Workflow<I, O> workflow(Workflow.Builder<I, O> steps);

    default void configure(WorkflowOptions.Builder options) {}

    /** The spec that this handler is for, or null if its own class is the spec. */
    default @Nullable Class<? extends WorkflowSpec<I, O>> workflowSpec() {
        return null;
    }
}
