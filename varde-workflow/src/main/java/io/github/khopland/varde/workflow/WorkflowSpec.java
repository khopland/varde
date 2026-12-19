package io.github.khopland.varde.workflow;

/**
 * Pure contract marker interface identifying a durable Varde workflow and its input/output types.
 *
 * <p>Use directly as a shared interface between starter and worker services (e.g.
 * {@code interface OrderFulfillmentSpec extends WorkflowSpec<OrderRequest, Receipt> {}}), or
 * implement {@link WorkflowHandler} / {@link VoidWorkflowHandler} directly on a single-service
 * handler class.
 *
 * @param <I> workflow input type
 * @param <O> workflow output type ({@link Void} for workflows without a result)
 */
public interface WorkflowSpec<I, O> {}
