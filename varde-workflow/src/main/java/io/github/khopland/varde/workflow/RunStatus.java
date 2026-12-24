package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** Where a run is in its life. The database holds the ordinals. */
@Experimental
public enum RunStatus {
    RUNNING,
    /** Nothing to do until a signal, a timer or a child wakes it. */
    WAITING,
    /** Undoing its steps, because it failed or was cancelled. */
    COMPENSATING,
    COMPLETED, FAILED, CANCELLED, TERMINATED,
    /** Something in its journal cannot be read or stored; {@link WorkflowAdmin#revive} continues it. */
    STUCK,
    /** An undo step kept failing; {@link WorkflowAdmin#revive} continues it. */
    COMPENSATION_FAILED;

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == CANCELLED || this == TERMINATED;
    }

    public boolean isOpen() {
        return !isTerminal();
    }

    @SuppressWarnings("EnumOrdinal")
    static RunStatus of(int code) {
        return values()[code];
    }

    @SuppressWarnings("EnumOrdinal")
    short code() {
        return (short) ordinal();
    }
}
