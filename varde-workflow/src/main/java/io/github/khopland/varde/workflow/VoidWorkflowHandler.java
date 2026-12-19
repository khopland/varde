package io.github.khopland.varde.workflow;

/**
 * Convenience {@link WorkflowHandler} for workflows without a return value ({@link Void} output).
 *
 * @param <I> workflow input type
 */
@FunctionalInterface
public interface VoidWorkflowHandler<I> extends WorkflowHandler<I, Void> {}
