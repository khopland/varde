package io.github.khopland.varde.workflow;

import io.github.khopland.varde.VardeException;
import java.util.UUID;
import org.jetbrains.annotations.ApiStatus.Experimental;

/** A run that someone waited for has failed, or was cancelled or terminated. */
@Experimental
public final class WorkflowFailedException extends VardeException {

    private final UUID runId;
    private final RunOutcome<?> outcome;

    public WorkflowFailedException(UUID runId, RunOutcome<?> outcome) {
        super("Workflow run " + runId + " " + outcome.status() + switch (outcome) {
            case RunOutcome.Failed<?>(WorkflowError error) -> ": " + error;
            case RunOutcome.Cancelled<?>(String reason) when reason != null -> ": " + reason;
            case RunOutcome.Terminated<?>(String reason) when reason != null -> ": " + reason;
            default -> "";
        });
        this.runId = runId;
        this.outcome = outcome;
    }

    public UUID runId() {
        return runId;
    }

    public RunOutcome<?> outcome() {
        return outcome;
    }
}
