package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;

/** A registered workflow and its driver topic {@code flow.<name>}. */
record WorkflowDefinition<I, O>(WorkflowRef<I, O> ref, WorkflowOptions options, WorkflowHandler<I, O> workflow) {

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
     * A driver task that activates {@code runId}. {@code COALESCE}: it merges into a wake-up of the run that has not run
     * yet, taking the earlier time, so a run never has more than one pending wake-up.
     */
    TaskDraft.Builder<String> wakeUp(UUID runId) {
        return TaskDraft.builder(topic(), runId.toString()).payload(runId.toString()).coalesce();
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
