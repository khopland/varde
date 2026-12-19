package io.github.khopland.varde.workflow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Plain-text error summary recorded on a failed, stuck, or failed-step workflow run. */
public record WorkflowError(String type, @Nullable String message, @Nullable String stackTrace) {

    public WorkflowError {
        Objects.requireNonNull(type, "type");
    }

    public static WorkflowError of(Throwable t) {
        Objects.requireNonNull(t, "t");
        java.io.StringWriter sw = new java.io.StringWriter();
        t.printStackTrace(new java.io.PrintWriter(sw));
        String trace = sw.toString();
        if (trace.length() > 8_000) {
            trace = trace.substring(0, 8_000) + "\n... (truncated)";
        }
        return new WorkflowError(t.getClass().getName(), t.getMessage(), trace);
    }

    @Override
    public String toString() {
        return message == null || message.isBlank() ? type : type + ": " + message;
    }
}
