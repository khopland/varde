package io.github.khopland.varde;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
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
@JsonPropertyOrder({
    "code", "severity", "headline", "location", "summary", "comparisons", "notes", "fixes", "docPath", "since"
})
public final class Diagnostic implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String code;
    private final Severity severity;
    private final String headline;
    private final @Nullable Location location;
    private final @Nullable String summary;
    private final List<Comparison> comparisons;
    private final List<String> notes;
    private final List<Fix> fixes;
    private final @Nullable String docPath;
    private final @Nullable Instant since;

    private Diagnostic(Builder b) {
        this.code = b.code;
        this.severity = b.severity;
        this.headline = b.headline;
        this.location = b.location;
        this.summary = b.summary;
        this.comparisons = List.copyOf(b.comparisons);
        this.notes = List.copyOf(b.notes);
        this.fixes = List.copyOf(b.fixes);
        this.docPath = b.docPath;
        this.since = b.since;
    }

    /** Stable, for example {@code VRD-E201} or {@code VRD-W501}. */
    @JsonProperty("code")
    public String code() {
        return code;
    }

    @JsonProperty("severity")
    public Severity severity() {
        return severity;
    }

    @JsonProperty("headline")
    public String headline() {
        return headline;
    }

    @JsonProperty("location")
    public @Nullable Location location() {
        return location;
    }

    @JsonProperty("summary")
    public @Nullable String summary() {
        return summary;
    }

    @JsonProperty("comparisons")
    public List<Comparison> comparisons() {
        return comparisons;
    }

    @JsonProperty("notes")
    public List<String> notes() {
        return notes;
    }

    @JsonProperty("fixes")
    public List<Fix> fixes() {
        return fixes;
    }

    @JsonProperty("docPath")
    public @Nullable String docPath() {
        return docPath;
    }

    @JsonProperty("since")
    public @Nullable Instant since() {
        return since;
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
     * One row of a structured side-by-side comparison (for example, {@code code} vs {@code database}, or
     * {@code handler} vs {@code queued topic}).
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

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof Diagnostic other
            && code.equals(other.code)
            && severity == other.severity
            && headline.equals(other.headline)
            && Objects.equals(location, other.location)
            && Objects.equals(summary, other.summary)
            && comparisons.equals(other.comparisons)
            && notes.equals(other.notes)
            && fixes.equals(other.fixes)
            && Objects.equals(docPath, other.docPath)
            && Objects.equals(since, other.since);
    }

    @Override
    public int hashCode() {
        return Objects.hash(code, severity, headline, location, summary, comparisons, notes, fixes,
            docPath, since);
    }

    @Override
    public String toString() {
        return "Diagnostic["
            + "code=" + code
            + ", severity=" + severity
            + ", headline=" + headline
            + ", location=" + location
            + ", summary=" + summary
            + ", comparisons=" + comparisons
            + ", notes=" + notes
            + ", fixes=" + fixes
            + ", docPath=" + docPath
            + ", since=" + since
            + ']';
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
            return new Diagnostic(this);
        }
    }
}
