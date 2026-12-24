package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** A {@link WorkflowHandler} for a workflow that returns nothing. */
@Experimental
@FunctionalInterface
public interface VoidWorkflowHandler<I> extends WorkflowHandler<I, Void> {}
