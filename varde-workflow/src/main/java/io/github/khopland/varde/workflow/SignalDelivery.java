package io.github.khopland.varde.workflow;

/** What became of a signal. */
public enum SignalDelivery {
    DELIVERED,
    /** The run already has a signal of this type with the same deduplication key. */
    DUPLICATE,
    NOT_FOUND,
    RUN_FINISHED
}
