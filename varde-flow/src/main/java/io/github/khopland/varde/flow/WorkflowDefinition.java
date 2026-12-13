package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Objects;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/** A registered workflow and its driver topic {@code flow.<name>}. */
record WorkflowDefinition<I, O>(WorkflowRef<I, O> ref, WorkflowOptions options, Workflow<I, O> workflow) {

    static final String TOPIC_PREFIX = "flow.";

    WorkflowDefinition {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(workflow, "workflow");
    }

    String name() {
        return ref.name();
    }

    /** The driver topic; a task's identifier and payload are the run id. */
    TopicRef<String> topic() {
        return TopicRef.of(TOPIC_PREFIX + ref.name(), String.class);
    }

    /**
     * One activation per run at a time ({@code SINGULAR} on the run id), one run per claim, and a driver that is never
     * dead-lettered by the engine for failing: the workflow's own {@link WorkflowOptions#retryPolicy()} decides when a
     * run fails, recorded in {@code flow_run}.
     */
    TopicOptions topicOptions() {
        return TopicOptions.builder()
            .ordering(Ordering.SINGULAR)
            .blockLaneOnDeadLetter(false)
            .batchSize(1)
            .concurrency(options.concurrency())
            .batchDeadline(options.activationDeadline())
            .retryPolicy(RetryPolicy.exponential(Duration.ofSeconds(1), Duration.ofMinutes(5)).forever())
            .retention(Retention.defaults().withSucceeded(Duration.ofDays(1)))
            .build();
    }
}
