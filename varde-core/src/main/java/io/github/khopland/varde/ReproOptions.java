package io.github.khopland.varde;

import java.util.Objects;

/**
 * Options controlling how a {@link ReproBundle} is exported by {@link VardeAdmin#exportRepro} or
 * {@code WorkflowAdmin.exportRepro}.
 *
 * @param redactor       PII and secret scrubber applied to headers and JSON payloads
 * @param includeBinary  whether non-JSON, non-text binary payloads (such as {@code "bin"}) are base64-encoded into
 *                       the bundle; {@code false} by default so opaque binary blobs cannot leak unredacted PII
 * @param includeLineage whether task exports include sibling lineage summaries (metadata only, no sibling payloads)
 * @param lineageLimit   maximum number of lineage rows to include when {@code includeLineage} is true
 */
public record ReproOptions(
    ReproRedactor redactor,
    boolean includeBinary,
    boolean includeLineage,
    int lineageLimit
) {
    public ReproOptions {
        Objects.requireNonNull(redactor, "redactor");
        Checks.atLeast(0, lineageLimit, "lineageLimit");
    }

    /** Safe defaults: default PII redaction, binary payloads omitted, up to 100 lineage summaries. */
    public static ReproOptions defaults() {
        return new ReproOptions(ReproRedactor.defaults(), false, true, 100);
    }

    /** Unredacted export including binary payloads; use only in trusted local or staging environments. */
    public static ReproOptions unredacted() {
        return new ReproOptions(ReproRedactor.NONE, true, true, 100);
    }

    public ReproOptions withRedactor(ReproRedactor redactor) {
        return new ReproOptions(redactor, includeBinary, includeLineage, lineageLimit);
    }

    public ReproOptions withIncludeBinary(boolean includeBinary) {
        return new ReproOptions(redactor, includeBinary, includeLineage, lineageLimit);
    }

    public ReproOptions withIncludeLineage(boolean includeLineage) {
        return new ReproOptions(redactor, includeBinary, includeLineage, lineageLimit);
    }

    public ReproOptions withLineageLimit(int lineageLimit) {
        return new ReproOptions(redactor, includeBinary, includeLineage, lineageLimit);
    }
}
