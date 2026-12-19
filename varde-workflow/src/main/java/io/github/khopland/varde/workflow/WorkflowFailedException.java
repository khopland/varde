package io.github.khopland.varde.workflow;

import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * Thrown by {@link RunHandle#await} or child workflow awaits when a run ends in {@link RunStatus#FAILED},
 * {@link RunStatus#CANCELLED}, or {@link RunStatus#TERMINATED}.
 */
public final class WorkflowFailedException extends VardeException {

    private final UUID runId;
    private final RunStatus status;
    private final @Nullable WorkflowError error;
    private final @Nullable String reason;

    public WorkflowFailedException(UUID runId, RunStatus status, @Nullable WorkflowError error, @Nullable String reason) {
        super(formatMessage(runId, status, error, reason));
        this.runId = Objects.requireNonNull(runId, "runId");
        this.status = Objects.requireNonNull(status, "status");
        this.error = error;
        this.reason = reason;
    }

    public UUID runId() {
        return runId;
    }

    public RunStatus status() {
        return status;
    }

    public @Nullable WorkflowError error() {
        return error;
    }

    public @Nullable String reason() {
        return reason;
    }

    private static String formatMessage(UUID runId, RunStatus status, @Nullable WorkflowError error,
                                        @Nullable String reason) {
        if (error != null) {
            return "Workflow run " + runId + " " + status + ": " + error;
        }
        if (reason != null && !reason.isBlank()) {
            return "Workflow run " + runId + " " + status + ": " + reason;
        }
        return "Workflow run " + runId + " " + status;
    }
}
