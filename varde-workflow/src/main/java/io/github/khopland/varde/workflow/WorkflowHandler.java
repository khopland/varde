package io.github.khopland.varde.workflow;

import org.jspecify.annotations.Nullable;

/**
 * Handler SPI for a batch-capable durable workflow built as a sequence of named steps.
 *
 * <p>Implement this interface directly on a class (for example a Spring {@code @Component}), or bind
 * a {@link WorkflowSpec} inline with {@link Workflow#forSpec(Class)}.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
@FunctionalInterface
public interface WorkflowHandler<I, O> extends WorkflowSpec<I, O> {

    /** Describes the durable pipeline steps of this workflow. Called once when registered. */
    Workflow<I, O> workflow(Workflow.Builder<I, O> steps);

    /** Optional hook to customize this workflow's {@link WorkflowOptions}. */
    default void configure(WorkflowOptions.Builder options) {}

    /**
     * Returns the {@link WorkflowSpec} class identifying this handler's name and input/output types.
     * Direct implementations return {@code null} (meaning the handler class itself is the spec).
     */
    default @Nullable Class<? extends WorkflowSpec<I, O>> workflowSpec() {
        return null;
    }
}
