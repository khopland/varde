package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A workflow: a plain method, with {@code if}, loops and variables between its steps:
 *
 * <pre>{@code
 * @VardeName("order-fulfillment")
 * final class OrderFlow implements WorkflowHandler<OrderRequest, Receipt> {
 *     public Receipt run(OrderRequest order, Flow flow) {
 *         var customer = flow.step("load", () -> customers.find(order.customerId()));
 *         if (customer.isNew()) {
 *             flow.await("approval", Approval.class, Duration.ofDays(2));
 *         }
 *         var charge = flow.step("charge", () -> payments.charge(customer, order));
 *         flow.sleep(Duration.ofHours(1));
 *         return flow.transact("paid", conn -> orders.markPaid(conn, charge));
 *     }
 * }
 * }</pre>
 *
 * <p>An exception that leaves the method fails the run. See {@link Flow} for what the code between the steps may do. For a
 * lambda instead of a class, use {@link Workflow#forSpec(Class)}.
 */
@Experimental
@FunctionalInterface
public interface WorkflowHandler<I, O> extends WorkflowSpec<I, O> {

    /** Returns what the run gives. {@code input} is null only if the run was started with null. */
    @Nullable O run(I input, Flow flow) throws Exception;

    default void configure(WorkflowOptions.Builder options) {}

    /** The spec that this handler is for, or null if its own class is the spec. */
    default @Nullable Class<? extends WorkflowSpec<I, O>> workflowSpec() {
        return null;
    }
}
