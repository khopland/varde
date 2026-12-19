package io.github.khopland.varde.micrometer;

import java.time.Duration;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.workflow.WorkflowObserver;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

/**
 * Micrometer metrics implementation of {@link WorkflowObserver} recording workflow activation durations
 * ({@code varde.workflow.activation.duration}), activation counts by outcome ({@code varde.workflow.activations}),
 * live step durations ({@code varde.workflow.step.duration}), and step counts ({@code varde.workflow.steps}).
 */
public final class MicrometerWorkflowObserver implements WorkflowObserver {

    public static final String ACTIVATION_DURATION = "varde.workflow.activation.duration";
    public static final String ACTIVATIONS = "varde.workflow.activations";
    public static final String STEP_DURATION = "varde.workflow.step.duration";
    public static final String STEPS = "varde.workflow.steps";

    private final MeterRegistry registry;
    private final Map<String, Timer> timers = new ConcurrentHashMap<>();
    private final Map<String, Counter> counters = new ConcurrentHashMap<>();

    public MicrometerWorkflowObserver(MeterRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void onActivationCompleted(
        String workflow,
        UUID runId,
        long activation,
        ActivationOutcome outcome,
        long durationNanos
    ) {
        String outcomeTag = outcome.name().toLowerCase(Locale.ROOT);

        timers.computeIfAbsent("act:" + workflow + ":" + outcomeTag, _ ->
            Timer.builder(ACTIVATION_DURATION)
                .description("Wall-clock duration of a workflow activation")
                .tag("workflow", workflow)
                .tag("outcome", outcomeTag)
                .register(registry)
        ).record(Duration.ofNanos(Math.max(0L, durationNanos)));

        counters.computeIfAbsent("acts:" + workflow + ":" + outcomeTag, _ ->
            Counter.builder(ACTIVATIONS)
                .description("Number of workflow activations by outcome")
                .tag("workflow", workflow)
                .tag("outcome", outcomeTag)
                .register(registry)
        ).increment();
    }

    @Override
    public void onStepCompleted(
        String workflow,
        UUID runId,
        String stepName,
        StepOutcome outcome,
        long durationNanos
    ) {
        String outcomeTag = outcome.name().toLowerCase(Locale.ROOT);

        if (outcome != StepOutcome.SKIPPED) {
            timers.computeIfAbsent("step:" + workflow + ":" + stepName + ":" + outcomeTag, _ ->
                Timer.builder(STEP_DURATION)
                    .description("Wall-clock duration of a live workflow step execution")
                    .tag("workflow", workflow)
                    .tag("step", stepName)
                    .tag("outcome", outcomeTag)
                    .register(registry)
            ).record(Duration.ofNanos(Math.max(0L, durationNanos)));
        }

        counters.computeIfAbsent("steps:" + workflow + ":" + stepName + ":" + outcomeTag, _ ->
            Counter.builder(STEPS)
                .description("Number of workflow step executions and replays by outcome")
                .tag("workflow", workflow)
                .tag("step", stepName)
                .tag("outcome", outcomeTag)
                .register(registry)
        ).increment();
    }
}
