package io.github.khopland.varde.flow;

import org.jspecify.annotations.Nullable;

/**
 * Convenience {@link WorkflowHandler} for workflows without a return value ({@code O = Void}).
 *
 * @param <I> workflow input type
 */
@FunctionalInterface
public interface VoidWorkflowHandler<I> extends WorkflowHandler<I, Void> {

    void execute(Flow flow, I input) throws Exception;

    @Override
    default @Nullable Void run(Flow flow, I input) throws Exception {
        execute(flow, input);
        return null;
    }
}
