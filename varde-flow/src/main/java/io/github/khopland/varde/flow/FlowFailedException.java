package io.github.khopland.varde.flow;

import java.util.Objects;

import io.github.khopland.varde.VardeException;

/** Thrown by {@link RunHandle#await} when the run did not complete: it failed, was cancelled or was terminated. */
public class FlowFailedException extends VardeException {

    private final transient RunOutcome<?> outcome;

    public FlowFailedException(String message, RunOutcome<?> outcome) {
        super(message);
        this.outcome = Objects.requireNonNull(outcome, "outcome");
    }

    /** The run's outcome: {@link RunOutcome.Failed}, {@link RunOutcome.Cancelled} or {@link RunOutcome.Terminated}. */
    public RunOutcome<?> outcome() {
        return outcome;
    }
}
