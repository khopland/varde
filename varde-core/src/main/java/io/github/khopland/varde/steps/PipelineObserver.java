package io.github.khopland.varde.steps;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

import io.github.khopland.varde.Decision;

import org.jspecify.annotations.Nullable;

/**
 * Watches the steps of a {@link Pipeline} run, for per-step timings, logs or metrics:
 *
 * <pre>{@code
 * Pipeline.<Order>builder()
 *     .provideBatchBy(CUSTOMER, ...)
 *     .withEach(Steps.<Order>each(...).named("score"))
 *     .observer(run -> registry.timer("orders.step", "step", run.name()).record(run.elapsed()))
 *     .build();
 * }</pre>
 *
 * <p>{@link #onStep} is called on the thread that ran the step (for a parallel branch, that branch's thread),
 * once per step and run, after the step has decided every task it was given. Steps with no active tasks left
 * are skipped and not reported. An exception thrown here is ignored; it never changes a task's outcome.
 */
@FunctionalInterface
public interface PipelineObserver {

    void onStep(StepRun run);

    /** Whether a step ran per task or once for the whole batch. */
    enum Kind { EACH, BATCH }

    /**
     * One step's run over the active tasks of a batch.
     *
     * @param step     the step's number, counted depth-first from 1, as in {@link PipelineValidationException}
     * @param name     the step's {@link EachStep#named name}, or a description from its keys
     *                 (e.g. {@code provides score, requires customer})
     * @param kind     per task or per batch
     * @param mode     how a per-task step went through the tasks; null for a batch step
     * @param tasks    how many tasks the step was given
     * @param stopped  the decisions of the tasks this step stopped (anything but success), by task id
     * @param elapsed  wall time from the step's start until it had decided every task
     */
    record StepRun(
        int step,
        String name,
        Kind kind,
        @Nullable Mode mode,
        int tasks,
        Map<Long, Decision> stopped,
        Duration elapsed
    ) {
        public StepRun {
            stopped = Collections.unmodifiableMap(new LinkedHashMap<>(stopped));
        }
    }
}
