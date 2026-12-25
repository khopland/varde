package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * A workflow written as a plain method, with {@code if}, loops and variables between its steps:
 *
 * <pre>{@code
 * @VardeName("order-fulfillment")
 * final class OrderFlow implements FlowHandler<OrderRequest, Receipt> {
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
 * <p>An exception that leaves the method fails the run. See {@link Flow} for what the code between the steps may do. For one
 * call that serves many runs at once, build the steps in a {@link WorkflowHandler} instead.
 */
@Experimental
@FunctionalInterface
@SuppressWarnings("FunctionalInterfaceMethodChanged") // a lambda of either is a workflow, in its own way
public interface FlowHandler<I, O> extends WorkflowHandler<I, O> {

    @Nullable O run(I input, Flow flow) throws Exception;

    @Override
    default Workflow<I, O> workflow(Workflow.Builder<I, O> steps) {
        return steps.method(this::run);
    }
}
