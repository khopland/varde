package io.github.khopland.varde.workflow;

import java.util.Objects;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TypeRef;

/** Registered workflow definition: descriptor, options, and compiled durable pipeline. */
final class WorkflowDefinition<I, O> {

    static final String TOPIC_PREFIX = "workflow.";
    static final TypeRef<String> STRING_TYPE = TypeRef.of(String.class);

    private final WorkflowDescriptor<I, O> descriptor;
    private final WorkflowOptions options;
    private final Workflow<I, O> workflow;
    private final String topicName;
    private final TopicOptions topicOptions;

    WorkflowDefinition(WorkflowDescriptor<I, O> descriptor, WorkflowOptions options, Workflow<I, O> workflow) {
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
        this.options = Objects.requireNonNull(options, "options");
        this.workflow = Objects.requireNonNull(workflow, "workflow");
        this.topicName = TOPIC_PREFIX + descriptor.name();
        this.topicOptions = TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .concurrency(options.concurrency())
            .batchSize(options.batchSize())
            .batchDeadline(options.activationDeadline())
            .retryPolicy(RetryPolicy.standard().forever())
            .retention(Retention.defaults())
            .build();
    }

    WorkflowDescriptor<I, O> descriptor() {
        return descriptor;
    }

    String name() {
        return descriptor.name();
    }

    TypeRef<I> inputType() {
        return descriptor.inputType();
    }

    TypeRef<O> outputType() {
        return descriptor.outputType();
    }

    WorkflowOptions options() {
        return options;
    }

    Workflow<I, O> workflow() {
        return workflow;
    }

    String topicName() {
        return topicName;
    }

    TopicOptions topicOptions() {
        return topicOptions;
    }
}
