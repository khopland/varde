package io.github.khopland.varde.flow;

import org.jspecify.annotations.Nullable;

/**
 * A durable workflow implementation written as plain Java (Tier 4), bound via
 * {@link Workflow#handle(WorkflowHandler)} or registered with
 * {@link VardeFlows.Builder#workflow(WorkflowRef, WorkflowHandler)}.
 *
 * <p>A run executes in <em>activations</em>. Each activation calls {@link #run} from the start and replays the
 * run's journal: every {@link Flow} call that completed in an earlier activation returns its recorded result
 * instead of running again, and execution continues from the first call with no record. So the code must be
 * deterministic: everything that can differ between activations (calls to other systems, the clock, random
 * values, waiting) has to go through {@link Flow}.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
@FunctionalInterface
public interface WorkflowHandler<I, O> {

    @Nullable O run(Flow flow, I input) throws Exception;
}
