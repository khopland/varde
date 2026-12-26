package io.github.khopland.varde.quarkus;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

import io.github.khopland.varde.workflow.Flow;
import io.github.khopland.varde.workflow.FlowHandler;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowSpec;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Makes a method of a CDI bean a workflow, with {@code if}, loops and variables between its steps:
 *
 * {@snippet :
 * @VardeName("order-fulfillment")
 * public interface OrderFlow extends WorkflowSpec<OrderRequest, Receipt> {}
 *
 * @VardeWorkflow(spec = OrderFlow.class)
 * Receipt fulfil(OrderRequest order, Flow flow) {
 *     var charge = flow.step("charge", () -> payments.charge(order));
 *     flow.sleep(Duration.ofHours(1));
 *     return flow.transact("paid", conn -> orders.markPaid(conn, charge));
 * }
 *
 * workflows.start(OrderFlow.class, "order-42", request);
 * }
 *
 * <p>The method takes a {@link Flow} and at most one other argument, the input of a run, in any order. It returns the result
 * of the run, or nothing. It runs again from the top each time a run goes on: see {@link Flow} for what the code between the
 * steps may do. An exception it throws fails the run. It can't be {@code @Transactional}, as it may run for long; use
 * {@link Flow#transact}. It must not be private or static. A class without a scope becomes a singleton.
 *
 * <p>The {@link WorkflowSpec} interface names the workflow, and lets the compiler check the input and the result where a run
 * is started. For a small workflow, a name will do: {@code @VardeWorkflow("order-fulfillment")}, started with
 * {@code workflows.start("order-fulfillment", "order-42", request, Receipt.class)}. That checks them only when it is
 * called.
 *
 * <p>The options come from {@code quarkus.varde.workflow.defaults.*} and {@code quarkus.varde.workflow.workflows.<name>.*}.
 * For options in code, write a {@link FlowHandler} bean.
 */
@Documented
@Experimental
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface VardeWorkflow {
    /**
     * The name of the workflow, if it has no {@link #spec}. {@link VardeWorkflows#start(String, String, Object, Class)}
     * takes it.
     */
    String value() default "";

    /** The interface that names the workflow, and declares what it takes and returns. */
    Class<? extends WorkflowSpec<?, ?>>[] spec() default {};
}
