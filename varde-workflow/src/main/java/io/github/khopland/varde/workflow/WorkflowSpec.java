package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * The name and types of a workflow, as an interface that starters and workers share. A {@link WorkflowHandler} is one too.
 *
 * @param <I> the input of a run
 * @param <O> what a run returns, {@link Void} for nothing
 */
@Experimental
public interface WorkflowSpec<I, O> {}
