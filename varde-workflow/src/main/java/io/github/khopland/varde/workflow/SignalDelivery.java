package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** What became of a signal. */
@Experimental
public enum SignalDelivery {
    DELIVERED,
    /** The run already has a signal of this type with the same deduplication key. */
    DUPLICATE,
    NOT_FOUND,
    RUN_FINISHED
}
