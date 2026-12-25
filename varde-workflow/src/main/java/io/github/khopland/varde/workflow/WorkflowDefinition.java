package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/** A registered workflow. */
record WorkflowDefinition<I, O>(WorkflowDescriptor<I, O> descriptor, WorkflowOptions options, Workflow<I, O> workflow) {

    static <I, O> WorkflowDefinition<I, O> of(
        WorkflowHandler<I, O> handler, Consumer<WorkflowOptions.Builder> defaults,
        Map<String, Consumer<WorkflowOptions.Builder>> overrides
    ) {
        WorkflowDescriptor<I, O> descriptor = WorkflowDescriptor.of(handler);
        Workflow<I, O> workflow = Objects.requireNonNull(handler.workflow(new Workflow.Builder<>(null, null)),
            "WorkflowHandler.workflow() returned null");
        WorkflowOptions.Builder options = WorkflowOptions.builder();
        defaults.accept(options);
        handler.configure(options);
        if (workflow != handler) {
            workflow.configure(options);
        }
        overrides.getOrDefault(descriptor.name(), _ -> {}).accept(options);
        return new WorkflowDefinition<>(descriptor, options.build(), workflow);
    }

    String name() {
        return descriptor.name();
    }

    /** The topic whose tasks tell runs of a workflow what has happened to them. */
    static String topic(String workflow) {
        return "workflow." + workflow;
    }

    TopicOptions topicOptions() {
        return TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(options.concurrency())
            .batchSize(options.batchSize())
            .batchDeadline(options.activationDeadline())
            .retryPolicy(RetryPolicy.standard().forever())
            .build();
    }
}
