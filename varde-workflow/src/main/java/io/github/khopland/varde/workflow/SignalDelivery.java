package io.github.khopland.varde.workflow;

/** Result of sending a signal to a workflow run. */
public enum SignalDelivery {
    /** The signal was stored in the run's inbox and the run was woken if waiting. */
    DELIVERED,
    /** A signal with the same {@code (run_id, signal_name, dedup_key)} was already delivered. */
    DUPLICATE,
    /** No matching open run was found for the target run id or business key. */
    NOT_FOUND,
    /** The target run had already finished. */
    RUN_FINISHED
}
