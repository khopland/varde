package io.github.khopland.varde.workflow;

import io.github.khopland.varde.engine.ExtensionJdbc;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.LinkedHashMap;
import java.util.Map;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Why a step or run failed. */
@Experimental
public record WorkflowError(String type, @Nullable String message, @Nullable String stackTrace) {

    static final WorkflowError UNKNOWN = new WorkflowError("WorkflowFailure", "Workflow failed", null);
    private static final int MAX_TRACE = 8_000;

    public static WorkflowError of(Throwable t) {
        StringWriter trace = new StringWriter();
        t.printStackTrace(new PrintWriter(trace));
        String text = trace.toString();
        return new WorkflowError(t.getClass().getName(), t.getMessage(),
            text.length() > MAX_TRACE ? text.substring(0, MAX_TRACE) + "\n... (truncated)" : text);
    }

    String json() {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("type", type);
        if (message != null) {
            fields.put("message", message.replace("\0", ""));
        }
        if (stackTrace != null) {
            fields.put("stackTrace", stackTrace.replace("\0", ""));
        }
        return ExtensionJdbc.headersJson(fields);
    }

    static @Nullable WorkflowError parse(@Nullable String json) {
        Map<String, String> fields = ExtensionJdbc.headers(json);
        String type = fields.get("type");
        return type == null ? null : new WorkflowError(type, fields.get("message"), fields.get("stackTrace"));
    }

    @Override
    public String toString() {
        return message == null || message.isBlank() ? type : type + ": " + message;
    }
}
