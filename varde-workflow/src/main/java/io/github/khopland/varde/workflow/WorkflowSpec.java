package io.github.khopland.varde.workflow;

/**
 * The name and types of a workflow, as an interface that starters and workers share. A {@link WorkflowHandler} is one too.
 *
 * @param <I> the input of a run
 * @param <O> what a run returns, {@link Void} for nothing
 */
public interface WorkflowSpec<I, O> {}
