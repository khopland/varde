package io.github.khopland.varde.flow;

import java.util.Objects;

/**
 * A workflow with its reference and options, for {@link VardeFlows.Builder#registration(WorkflowRegistration)}
 * (and, later, Spring {@code @Bean} discovery).
 */
public record WorkflowRegistration<I, O>(WorkflowRef<I, O> ref, WorkflowOptions options, WorkflowHandler<I, O> workflow) {

    public WorkflowRegistration {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(workflow, "workflow");
    }

    public static <I, O> WorkflowRegistration<I, O> of(WorkflowRef<I, O> ref, WorkflowHandler<I, O> workflow) {
        return new WorkflowRegistration<>(ref, WorkflowOptions.defaults(), workflow);
    }

    public static <I, O> WorkflowRegistration<I, O> of(
        WorkflowRef<I, O> ref, WorkflowOptions options, WorkflowHandler<I, O> workflow) {
        return new WorkflowRegistration<>(ref, options, workflow);
    }
}
