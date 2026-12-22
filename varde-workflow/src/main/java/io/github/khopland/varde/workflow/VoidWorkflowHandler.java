package io.github.khopland.varde.workflow;

/** A {@link WorkflowHandler} for a workflow that returns nothing. */
@FunctionalInterface
public interface VoidWorkflowHandler<I> extends WorkflowHandler<I, Void> {}
