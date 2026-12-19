package io.github.khopland.varde.workflow;

import java.util.UUID;

import io.github.khopland.varde.VardeException;

/** Raised when a fenced checkpoint write detects that a newer activation owns the run. */
final class FenceLostException extends VardeException {

    private final UUID runId;
    private final long activation;

    FenceLostException(UUID runId, long activation) {
        super("Activation " + activation + " lost its fence on workflow run " + runId);
        this.runId = runId;
        this.activation = activation;
    }

    UUID runId() {
        return runId;
    }

    long activation() {
        return activation;
    }
}
