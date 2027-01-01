package io.github.khopland.varde;

/** State of a task that is still in {@code varde.run_queue}. */
public enum QueueState {
    READY,
    ACTIVE,
    /** Delayed, retrying after a failure, or postponed with {@link Decision#later}. */
    SCHEDULED,
    /** Parked via {@link Decision#suspend}, {@link TaskDraft.Builder#suspended}, or {@link TaskAdmin#suspend}. */
    SUSPENDED
}
