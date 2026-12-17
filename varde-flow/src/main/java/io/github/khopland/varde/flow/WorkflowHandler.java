package io.github.khopland.varde.flow;

import org.jspecify.annotations.Nullable;

/**
 * Handler-class SPI for a durable workflow written as plain Java.
 *
 * <p>A run executes in <em>activations</em>. Each activation calls {@link #run} from the start and
 * replays the run's journal: every {@link Flow} call that completed in an earlier activation
 * returns its recorded result instead of running again, and execution continues from the first call
 * with no record. Everything that may differ between activations (calls to other systems, the clock,
 * random values, waiting) must go through {@link Flow}.
 *
 * <p>Override {@link #configure(WorkflowOptions.Builder)} only when customizing options in code;
 * classes using default or externally configured options need only implement {@link #run}.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
@FunctionalInterface
public interface WorkflowHandler<I, O> extends WorkflowSpec<I, O> {

    @Nullable O run(Flow flow, I input) throws Exception;

    /** Optional hook to customize this workflow's {@link WorkflowOptions}. */
    default void configure(WorkflowOptions.Builder options) {}
}
