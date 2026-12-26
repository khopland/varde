package io.github.khopland.varde.workflow;

import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.UnreadablePayloadException;
import io.github.khopland.varde.VardeSetupException;
import io.github.khopland.varde.engine.ExtensionJdbc;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** Why a step or run failed. */
@Experimental
public record WorkflowError(
    String type,
    @Nullable String message,
    @Nullable String stackTrace,
    @Nullable Diagnostic diagnostic
) {

    public WorkflowError(String type, @Nullable String message, @Nullable String stackTrace) {
        this(type, message, stackTrace, null);
    }

    static final WorkflowError UNKNOWN = new WorkflowError("WorkflowFailure", "Workflow failed", null, null);
    private static final int MAX_TRACE = 8_000;

    public static WorkflowError of(Throwable t) {
        StringWriter trace = new StringWriter();
        t.printStackTrace(new PrintWriter(trace));
        String text = trace.toString();
        Diagnostic diag = switch (t) {
            case CheckpointException ce -> ce.diagnostic();
            case UnreadablePayloadException upe -> upe.diagnostic();
            case VardeSetupException vse -> vse.diagnostic();
            default -> null;
        };
        return new WorkflowError(t.getClass().getName(), t.getMessage(),
            text.length() > MAX_TRACE ? text.substring(0, MAX_TRACE) + "\n... (truncated)" : text, diag);
    }

    String json() {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("type", type);
        if (message != null) {
            fields.put("message", sanitize(message));
        }
        if (stackTrace != null) {
            fields.put("stackTrace", sanitize(stackTrace));
        }
        if (diagnostic != null) {
            encodeDiagnostic(fields, diagnostic);
        }
        return ExtensionJdbc.headersJson(fields);
    }

    static @Nullable WorkflowError parse(@Nullable String json) {
        Map<String, String> fields = ExtensionJdbc.headers(json);
        String type = fields.get("type");
        return type == null ? null
            : new WorkflowError(type, fields.get("message"), fields.get("stackTrace"), decodeDiagnostic(fields));
    }

    private static void encodeDiagnostic(Map<String, String> fields, Diagnostic d) {
        fields.put("diag.code", sanitize(d.code()));
        fields.put("diag.severity", d.severity().name());
        fields.put("diag.headline", sanitize(d.headline()));
        if (d.location() != null) {
            fields.put("diag.loc.kind", d.location().kind().name());
            fields.put("diag.loc.label", sanitize(d.location().label()));
            if (d.location().detail() != null) {
                fields.put("diag.loc.detail", sanitize(d.location().detail()));
            }
        }
        if (d.summary() != null) {
            fields.put("diag.summary", sanitize(d.summary()));
        }
        for (int i = 0; i < d.comparisons().size(); i++) {
            Diagnostic.Comparison c = d.comparisons().get(i);
            String prefix = "diag.cmp." + i + ".";
            fields.put(prefix + "field", sanitize(c.field()));
            fields.put(prefix + "leftLabel", sanitize(c.leftLabel()));
            if (c.left() != null) {
                fields.put(prefix + "left", sanitize(c.left()));
            }
            fields.put(prefix + "rightLabel", sanitize(c.rightLabel()));
            if (c.right() != null) {
                fields.put(prefix + "right", sanitize(c.right()));
            }
        }
        for (int i = 0; i < d.notes().size(); i++) {
            fields.put("diag.note." + i, sanitize(d.notes().get(i)));
        }
        for (int i = 0; i < d.fixes().size(); i++) {
            Diagnostic.Fix f = d.fixes().get(i);
            String prefix = "diag.fix." + i + ".";
            fields.put(prefix + "title", sanitize(f.title()));
            if (f.snippet() != null) {
                fields.put(prefix + "snippet", sanitize(f.snippet()));
            }
            if (f.language() != null) {
                fields.put(prefix + "language", sanitize(f.language()));
            }
        }
        if (d.docPath() != null) {
            fields.put("diag.doc", sanitize(d.docPath()));
        }
        if (d.since() != null) {
            fields.put("diag.since", d.since().toString());
        }
    }

    private static @Nullable Diagnostic decodeDiagnostic(Map<String, String> fields) {
        String code = fields.get("diag.code");
        String headline = fields.get("diag.headline");
        if (code == null || headline == null) {
            return null;
        }
        Diagnostic.Severity severity;
        try {
            severity = Diagnostic.Severity.valueOf(fields.getOrDefault("diag.severity", "ERROR"));
        } catch (IllegalArgumentException e) {
            severity = Diagnostic.Severity.ERROR;
        }
        Diagnostic.Builder b = switch (severity) {
            case ERROR -> Diagnostic.error(code, headline);
            case WARNING -> Diagnostic.warning(code, headline);
            case INFO -> Diagnostic.info(code, headline);
        };
        String locLabel = fields.get("diag.loc.label");
        if (locLabel != null) {
            Diagnostic.Location.Kind kind;
            try {
                kind = Diagnostic.Location.Kind.valueOf(fields.getOrDefault("diag.loc.kind", "RUNTIME"));
            } catch (IllegalArgumentException e) {
                kind = Diagnostic.Location.Kind.RUNTIME;
            }
            b.location(kind, locLabel, fields.get("diag.loc.detail"));
        }
        b.summary(fields.get("diag.summary"));
        for (int i = 0; ; i++) {
            String prefix = "diag.cmp." + i + ".";
            String field = fields.get(prefix + "field");
            if (field == null) {
                break;
            }
            b.comparison(
                field,
                fields.getOrDefault(prefix + "leftLabel", "left"),
                fields.get(prefix + "left"),
                fields.getOrDefault(prefix + "rightLabel", "right"),
                fields.get(prefix + "right")
            );
        }
        for (int i = 0; ; i++) {
            String note = fields.get("diag.note." + i);
            if (note == null) {
                break;
            }
            b.note(note);
        }
        for (int i = 0; ; i++) {
            String prefix = "diag.fix." + i + ".";
            String title = fields.get(prefix + "title");
            if (title == null) {
                break;
            }
            b.fix(title, fields.get(prefix + "snippet"), fields.get(prefix + "language"));
        }
        b.doc(fields.get("diag.doc"));
        String since = fields.get("diag.since");
        if (since != null) {
            try {
                b.since(Instant.parse(since));
            } catch (RuntimeException ignored) {
                // ignore malformed timestamp
            }
        }
        return b.build();
    }

    private static String sanitize(String s) {
        return s.replace("\0", "");
    }

    @Override
    public String toString() {
        return message == null || message.isBlank() ? type : type + ": " + message;
    }
}
