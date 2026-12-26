package io.github.khopland.varde;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Structured, compiler-style diagnostic for startup failures, runtime errors, health checks, and {@link Diagnosis}
 * findings.
 *
 * <p>Each diagnostic carries a stable error or warning code (for example {@code VRD-E201} or {@code VRD-W501}), a
 * concise headline, optional location, structured side-by-side comparisons (such as code vs database), explanatory
 * notes, copy-pasteable fixes, and a documentation anchor. Use {@link #renderPlain()} for plain-text logs and
 * {@link #renderAnsi()} for color-capable developer terminals.
 */
public record Diagnostic(
    String code,
    Severity severity,
    String headline,
    @Nullable Location location,
    @Nullable String summary,
    List<Comparison> comparisons,
    List<String> notes,
    List<Fix> fixes,
    @Nullable String docPath,
    @Nullable Instant since
) implements Serializable {

    private static final long serialVersionUID = 1L;

    public Diagnostic {
        Objects.requireNonNull(code, "code");
        Objects.requireNonNull(severity, "severity");
        Objects.requireNonNull(headline, "headline");
        comparisons = List.copyOf(comparisons);
        notes = List.copyOf(notes);
        fixes = List.copyOf(fixes);
    }

    /** Severity level of a {@link Diagnostic}. */
    public enum Severity {
        ERROR,
        WARNING,
        INFO
    }

    /** Where a diagnostic originates: source code, configuration property, database object, or runtime entity. */
    public record Location(Kind kind, String label, @Nullable String detail) implements Serializable {

        private static final long serialVersionUID = 1L;

        public Location {
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(label, "label");
        }

        public enum Kind {
            SOURCE,
            PROPERTY,
            DATABASE,
            RUNTIME
        }
    }

    /**
     * One row of a structured side-by-side comparison (for example, {@code code} vs {@code database},
     * {@code journal} vs {@code current code}, or {@code method} vs {@code TopicSpec}).
     */
    public record Comparison(
        String field,
        String leftLabel,
        @Nullable String left,
        String rightLabel,
        @Nullable String right
    ) implements Serializable {

        private static final long serialVersionUID = 1L;

        public Comparison {
            Objects.requireNonNull(field, "field");
            Objects.requireNonNull(leftLabel, "leftLabel");
            Objects.requireNonNull(rightLabel, "rightLabel");
        }
    }

    /** One actionable remediation step, optionally accompanied by a copy-pasteable snippet. */
    public record Fix(String title, @Nullable String snippet, @Nullable String language) implements Serializable {

        private static final long serialVersionUID = 1L;

        public Fix {
            Objects.requireNonNull(title, "title");
        }
    }

    /** Starts a builder for an {@link Severity#ERROR} diagnostic. */
    public static Builder error(String code, String headline) {
        return new Builder(code, Severity.ERROR, headline);
    }

    /** Starts a builder for a {@link Severity#WARNING} diagnostic. */
    public static Builder warning(String code, String headline) {
        return new Builder(code, Severity.WARNING, headline);
    }

    /** Starts a builder for an {@link Severity#INFO} diagnostic. */
    public static Builder info(String code, String headline) {
        return new Builder(code, Severity.INFO, headline);
    }

    /** Renders this diagnostic as plain text suitable for logs and exception messages. */
    public String renderPlain() {
        return DiagnosticRenderer.render(this, DiagnosticRenderer.Style.PLAIN);
    }

    /** Renders this diagnostic with ANSI colors for developer terminals. */
    public String renderAnsi() {
        return DiagnosticRenderer.render(this, DiagnosticRenderer.Style.ANSI);
    }

    /** Renders the problem portion (header, location, summary, comparisons, notes) without fixes. */
    public String renderDescription(boolean ansi) {
        return DiagnosticRenderer.renderDescription(this, ansi ? DiagnosticRenderer.Style.ANSI : DiagnosticRenderer.Style.PLAIN);
    }

    /** Renders the remediation portion (fixes and documentation link). */
    public String renderAction(boolean ansi) {
        return DiagnosticRenderer.renderAction(this, ansi ? DiagnosticRenderer.Style.ANSI : DiagnosticRenderer.Style.PLAIN);
    }

    public static final class Builder {

        private final String code;
        private final Severity severity;
        private final String headline;
        private @Nullable Location location;
        private @Nullable String summary;
        private final List<Comparison> comparisons = new ArrayList<>();
        private final List<String> notes = new ArrayList<>();
        private final List<Fix> fixes = new ArrayList<>();
        private @Nullable String docPath;
        private @Nullable Instant since;

        private Builder(String code, Severity severity, String headline) {
            this.code = Objects.requireNonNull(code, "code");
            this.severity = Objects.requireNonNull(severity, "severity");
            this.headline = Objects.requireNonNull(headline, "headline");
        }

        public Builder location(Location.Kind kind, String label) {
            return location(kind, label, null);
        }

        public Builder location(Location.Kind kind, String label, @Nullable String detail) {
            this.location = new Location(kind, label, detail);
            return this;
        }

        public Builder location(@Nullable Location location) {
            this.location = location;
            return this;
        }

        public Builder summary(@Nullable String summary) {
            this.summary = summary;
            return this;
        }

        public Builder comparison(Comparison comparison) {
            this.comparisons.add(Objects.requireNonNull(comparison, "comparison"));
            return this;
        }

        public Builder comparisons(List<Comparison> comparisons) {
            this.comparisons.addAll(comparisons);
            return this;
        }

        public Builder comparison(
            String field, String leftLabel, @Nullable String left, String rightLabel, @Nullable String right
        ) {
            this.comparisons.add(new Comparison(field, leftLabel, left, rightLabel, right));
            return this;
        }

        public Builder note(String note) {
            this.notes.add(Objects.requireNonNull(note, "note"));
            return this;
        }

        public Builder fix(String title) {
            this.fixes.add(new Fix(title, null, null));
            return this;
        }

        public Builder fix(String title, @Nullable String snippet, @Nullable String language) {
            this.fixes.add(new Fix(title, snippet, language));
            return this;
        }

        public Builder doc(@Nullable String docPath) {
            this.docPath = docPath;
            return this;
        }

        public Builder since(@Nullable Instant since) {
            this.since = since;
            return this;
        }

        public Diagnostic build() {
            return new Diagnostic(
                code, severity, headline, location, summary, comparisons, notes, fixes, docPath, since
            );
        }
    }
}
