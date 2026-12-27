package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.InternalTopicRegistrar;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.function.Consumer;

/**
 * A registered workflow.
 *
 * @param ownDeadline whether the application has set the activation deadline
 * @param signals     the signals that runs on this node have got to a wait for, by name
 */
record WorkflowDefinition<I, O>(
    WorkflowDescriptor<I, O> descriptor, WorkflowOptions options, WorkflowHandler<I, O> handler, boolean ownDeadline,
    Map<String, Class<?>> signals
) {

    static <I, O> WorkflowDefinition<I, O> of(
        WorkflowHandler<I, O> handler, Consumer<WorkflowOptions.Builder> defaults,
        Map<String, Consumer<WorkflowOptions.Builder>> overrides
    ) {
        WorkflowDescriptor<I, O> descriptor = WorkflowDescriptor.of(handler);
        WorkflowOptions.Builder options = WorkflowOptions.builder();
        defaults.accept(options);
        handler.configure(options);
        overrides.getOrDefault(descriptor.name(), _ -> {}).accept(options);
        return new WorkflowDefinition<>(descriptor, options.build(), handler, options.hasActivationDeadline(),
            new ConcurrentSkipListMap<>());
    }

    String name() {
        return descriptor.name();
    }

    /** The topic whose tasks tell runs of a workflow what has happened to them. */
    static String topic(String workflow) {
        return "workflow." + workflow;
    }

    TopicOptions topicOptions(InternalTopicRegistrar registrar) {
        return TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(options.concurrency())
            .batchSize(options.batchSize())
            .batchDeadline(ownDeadline ? options.activationDeadline() : registrar.defaultDeadline(options.activationDeadline()))
            .retryPolicy(RetryPolicy.standard().forever())
            .build();
    }
}
