package io.github.khopland.varde.flow;

import java.util.Optional;

/**
 * Durable execution context of Varde Flow.
 *
 * <p>The workflow context itself (Tier 4) arrives in a later release; today this type exposes the idempotency key
 * of the checkpointed step that is currently running.
 */
public interface Flow {

    /**
     * The deterministic idempotency key of the step running on this thread, or empty outside a step.
     *
     * <p>Inside a {@link Checkpoints} step (including every method called through {@link Checkpoints#use(Object)})
     * the key is {@code "<topic>:<taskId>:<seq>"}: the same on every retry of the same step, and different for
     * every step of the task. A revived dead letter runs under a new task id but keeps the keys of the task it was
     * revived from, so a step that is retried after a revive reuses its key. Pass it to external APIs that deduplicate requests (payment providers, e-mail
     * services) so a step that ran but whose checkpoint was not saved is not applied twice.
     *
     * <p>Bound with a {@link ScopedValue}, so it is visible to code the step calls on the same thread, and to
     * structured-concurrency subtasks it forks, but not to unrelated threads.
     */
    static Optional<String> currentIdempotencyKey() {
        return FlowScope.currentIdempotencyKey();
    }
}
