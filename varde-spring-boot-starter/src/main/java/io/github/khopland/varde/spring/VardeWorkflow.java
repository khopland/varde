package io.github.khopland.varde.spring;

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
import org.springframework.aot.hint.annotation.Reflective;

/**
 * Makes a method of a Spring bean a workflow, with {@code if}, loops and variables between its steps:
 *
 * {@snippet :
 * @VardeWorkflow("order-fulfillment")
 * Receipt fulfil(OrderRequest order, Flow flow) {
 *     var charge = flow.step("charge", () -> payments.charge(order));
 *     flow.sleep(Duration.ofHours(1));
 *     return flow.transact("paid", conn -> orders.markPaid(conn, charge));
 * }
 *
 * workflows.start("order-fulfillment", "order-42", request, Receipt.class);
 * }
 *
 * <p>The method takes a {@link Flow} and at most one other argument, the input of a run, in any order. It returns the result
 * of the run, or nothing. It runs again from the top each time a run goes on: see {@link Flow} for what the code between the
 * steps may do. An exception it throws fails the run. It can't be {@code @Transactional}, as it may run for long; use
 * {@link Flow#transact}.
 *
 * <p>With a {@link WorkflowSpec} interface as {@link #spec}, runs are started by that interface instead, which also names
 * the workflow: {@code workflows.start(OrderFlow.class, "order-42", request)}.
 *
 * <p>The options come from {@code varde.workflow.defaults.*} and {@code varde.workflow.workflows.<name>.*}. For options in
 * code, write a {@link FlowHandler} bean.
 */
@Documented
@Experimental
@Reflective
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface VardeWorkflow {

    /** The name of the workflow, which {@link VardeWorkflows#start(String, String, Object, Class)} takes. */
    String value() default "";

    /** The interface that names the workflow instead, and declares what it takes and returns. */
    Class<? extends WorkflowSpec<?, ?>>[] spec() default {};
}
