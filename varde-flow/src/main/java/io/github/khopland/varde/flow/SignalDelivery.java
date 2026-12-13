package io.github.khopland.varde.flow;

/** What became of a signal sent with {@link VardeFlows#signal} or {@link RunHandle#signal}. */
public enum SignalDelivery {
    /** Stored in the run's inbox; the run is woken to receive it. */
    DELIVERED,
    /** A signal with the same name and deduplication key was already delivered to the run; nothing was stored. */
    DUPLICATE,
    /** The run does not exist or has finished; nothing was stored. */
    RUN_NOT_OPEN
}
