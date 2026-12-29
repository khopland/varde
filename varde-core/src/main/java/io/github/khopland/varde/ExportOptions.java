package io.github.khopland.varde;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Redaction and safety options for {@link VardeAdmin#exportTask(long, ExportOptions)} and
 * {@link TaskExport#redact(ExportOptions)}.
 *
 * <p>Use these when exporting production tasks for bug reports or committed JUnit regression tests so that
 * credentials, PII, or sensitive step results are stripped before the bundle leaves production.
 */
public final class ExportOptions {

    /** Default replacement value for redacted headers. */
    public static final String DEFAULT_REDACTION_PLACEHOLDER = "[REDACTED]";

    private static final ExportOptions DEFAULTS = builder().build();

    private final Set<String> redactedHeaders;
    private final boolean redactAllHeaders;
    private final boolean omitPayload;
    private final @Nullable String replacementContentType;
    private final byte @Nullable [] replacementPayload;
    private final boolean omitOnceResults;
    private final boolean omitSignals;
    private final boolean omitErrorTraces;
    private final String redactionPlaceholder;

    private ExportOptions(Builder b) {
        this.redactedHeaders = Collections.unmodifiableSet(new LinkedHashSet<>(b.redactedHeaders));
        this.redactAllHeaders = b.redactAllHeaders;
        this.omitPayload = b.omitPayload;
        this.replacementContentType = b.replacementContentType;
        this.replacementPayload = b.replacementPayload != null ? b.replacementPayload.clone() : null;
        this.omitOnceResults = b.omitOnceResults;
        this.omitSignals = b.omitSignals;
        this.omitErrorTraces = b.omitErrorTraces;
        this.redactionPlaceholder = b.redactionPlaceholder;
    }

    /** Exports the full task state with no redaction. */
    public static ExportOptions defaults() {
        return DEFAULTS;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Lowercased header names whose values are replaced with {@link #redactionPlaceholder()}. */
    public Set<String> redactedHeaders() {
        return redactedHeaders;
    }

    /** Whether every header value is replaced with {@link #redactionPlaceholder()}. */
    public boolean redactAllHeaders() {
        return redactAllHeaders;
    }

    /** Whether a header with {@code name} should be redacted (case-insensitive). */
    public boolean shouldRedactHeader(String name) {
        Objects.requireNonNull(name, "name");
        return redactAllHeaders || redactedHeaders.contains(name.toLowerCase(Locale.ROOT));
    }

    /** Whether the payload is omitted (exported as {@code null}). */
    public boolean omitPayload() {
        return omitPayload;
    }

    /** Content type of the replacement payload, or {@code null} if the payload is not replaced. */
    public @Nullable String replacementContentType() {
        return replacementContentType;
    }

    /** Defensive copy of the replacement payload bytes, or {@code null} if the payload is not replaced. */
    public byte @Nullable [] replacementPayload() {
        return replacementPayload != null ? replacementPayload.clone() : null;
    }

    /** Whether saved {@link Task#once} step results are omitted from the export. */
    public boolean omitOnceResults() {
        return omitOnceResults;
    }

    /** Whether received/timed-out signals are omitted from the export. */
    public boolean omitSignals() {
        return omitSignals;
    }

    /** Whether exception stack traces are stripped from exported attempt errors. */
    public boolean omitErrorTraces() {
        return omitErrorTraces;
    }

    /** Placeholder written in place of redacted header values. */
    public String redactionPlaceholder() {
        return redactionPlaceholder;
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) {
            return true;
        }
        return o instanceof ExportOptions other
            && redactedHeaders.equals(other.redactedHeaders)
            && redactAllHeaders == other.redactAllHeaders
            && omitPayload == other.omitPayload
            && Objects.equals(replacementContentType, other.replacementContentType)
            && Arrays.equals(replacementPayload, other.replacementPayload)
            && omitOnceResults == other.omitOnceResults
            && omitSignals == other.omitSignals
            && omitErrorTraces == other.omitErrorTraces
            && redactionPlaceholder.equals(other.redactionPlaceholder);
    }

    @Override
    public int hashCode() {
        int result = Objects.hash(redactedHeaders, redactAllHeaders, omitPayload, replacementContentType,
            omitOnceResults, omitSignals, omitErrorTraces, redactionPlaceholder);
        return 31 * result + Arrays.hashCode(replacementPayload);
    }

    @Override
    public String toString() {
        return "ExportOptions["
            + "redactedHeaders=" + redactedHeaders
            + ", redactAllHeaders=" + redactAllHeaders
            + ", omitPayload=" + omitPayload
            + ", replacementContentType=" + replacementContentType
            + ", omitOnceResults=" + omitOnceResults
            + ", omitSignals=" + omitSignals
            + ", omitErrorTraces=" + omitErrorTraces
            + ']';
    }

    /** Builder for {@link ExportOptions}. */
    public static final class Builder {
        private final Set<String> redactedHeaders = new LinkedHashSet<>();
        private boolean redactAllHeaders;
        private boolean omitPayload;
        private @Nullable String replacementContentType;
        private byte @Nullable [] replacementPayload;
        private boolean omitOnceResults;
        private boolean omitSignals;
        private boolean omitErrorTraces;
        private String redactionPlaceholder = DEFAULT_REDACTION_PLACEHOLDER;

        private Builder() {}

        /** Redacts the value of {@code headerName} (matched case-insensitively). */
        public Builder redactHeader(String headerName) {
            String checked = Checks.notBlank(headerName, "headerName");
            this.redactedHeaders.add(checked.toLowerCase(Locale.ROOT));
            return this;
        }

        /** Redacts the values of all given header names (matched case-insensitively). */
        public Builder redactHeaders(String... headerNames) {
            Objects.requireNonNull(headerNames, "headerNames");
            for (String name : headerNames) {
                redactHeader(name);
            }
            return this;
        }

        /** Redacts the values of all given header names (matched case-insensitively). */
        public Builder redactHeaders(Collection<String> headerNames) {
            Objects.requireNonNull(headerNames, "headerNames");
            for (String name : headerNames) {
                redactHeader(name);
            }
            return this;
        }

        /** Redacts every header value while preserving header names. */
        public Builder redactAllHeaders() {
            this.redactAllHeaders = true;
            return this;
        }

        /** Omits the task payload from the exported bundle (sets it to {@code null}). */
        public Builder omitPayload() {
            this.omitPayload = true;
            this.replacementContentType = null;
            this.replacementPayload = null;
            return this;
        }

        /** Replaces the task payload with sanitized bytes and content type. */
        public Builder replacePayload(String contentType, byte[] payload) {
            this.omitPayload = false;
            this.replacementContentType = Checks.notBlank(contentType, "contentType");
            this.replacementPayload = Objects.requireNonNull(payload, "payload").clone();
            return this;
        }

        /** Replaces the task payload with UTF-8 text ({@code contentType = "text"}). */
        public Builder replacePayloadText(String text) {
            Objects.requireNonNull(text, "text");
            return replacePayload("text", text.getBytes(StandardCharsets.UTF_8));
        }

        /** Replaces the task payload with UTF-8 JSON ({@code contentType = "json"}). */
        public Builder replacePayloadJson(String json) {
            Objects.requireNonNull(json, "json");
            return replacePayload("json", json.getBytes(StandardCharsets.UTF_8));
        }

        /** Omits saved {@link Task#once} step results from the exported bundle. */
        public Builder omitOnceResults() {
            this.omitOnceResults = true;
            return this;
        }

        /** Omits received and timed-out signals from the exported bundle. */
        public Builder omitSignals() {
            this.omitSignals = true;
            return this;
        }

        /** Strips exception stack traces from attempt errors while keeping error messages. */
        public Builder omitErrorTraces() {
            this.omitErrorTraces = true;
            return this;
        }

        /** Placeholder string written in place of redacted header values. */
        public Builder redactionPlaceholder(String placeholder) {
            this.redactionPlaceholder = Objects.requireNonNull(placeholder, "placeholder");
            return this;
        }

        public ExportOptions build() {
            return new ExportOptions(this);
        }
    }
}
