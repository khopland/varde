package io.github.khopland.varde.compiler;

import java.util.Locale;

import org.jspecify.annotations.Nullable;

/**
 * Compile-time diagnostic rules enforced by {@link VardeCompilerProcessor}.
 *
 * <p>Every rule can be suppressed locally with {@code @SuppressWarnings("varde:<id>")} (or
 * {@code @SuppressWarnings("varde:all")}) and configured globally with
 * {@code -Avarde.severity.<id>=ERROR|WARN|OFF}.
 */
public enum VardeRule {

    NON_DETERMINISM("non-determinism", Severity.ERROR),
    FLOW_IN_STEP("flow-in-step", Severity.ERROR),
    IDEMPOTENCY_KEY_OUTSIDE_STEP("idempotency-key-outside-step", Severity.ERROR),
    FLOW_ESCAPE("flow-escape", Severity.ERROR),
    UNTYPED_GENERIC_STEP("untyped-generic-step", Severity.ERROR),
    MISPLACED_COMPENSATE("misplaced-compensate", Severity.ERROR),
    CONTINUE_AS_NEW("continue-as-new", Severity.ERROR),
    INVALID_NAME("invalid-name", Severity.ERROR),
    WORKFLOW_SIGNATURE("workflow-signature", Severity.ERROR),
    TRANSACTIONAL_WORKFLOW("transactional-workflow", Severity.ERROR),
    TASK_SIGNATURE("task-signature", Severity.ERROR),
    SCHEDULED_SIGNATURE("scheduled-signature", Severity.ERROR),
    BUILDER_INVALID("builder-invalid", Severity.ERROR),
    MISSING_NAME("missing-name", Severity.WARN),
    DUPLICATE_NAME("duplicate-name", Severity.ERROR),
    RAW_TYPE_REF("raw-type-ref", Severity.ERROR),
    NON_SERIALIZABLE_PAYLOAD("non-serializable-payload", Severity.WARN),
    SCHEMA_BREAKING_CHANGE("schema-breaking-change", Severity.ERROR);

    /** Configured severity for a {@link VardeRule}. */
    public enum Severity {
        ERROR,
        WARN,
        OFF
    }

    private final String id;
    private final Severity defaultSeverity;

    VardeRule(String id, Severity defaultSeverity) {
        this.id = id;
        this.defaultSeverity = defaultSeverity;
    }

    /** Short kebab-case identifier, e.g. {@code "non-determinism"}. */
    public String id() {
        return id;
    }

    /** Full diagnostic code, e.g. {@code "varde:non-determinism"}. */
    public String code() {
        return "varde:" + id;
    }

    /** Default severity when no {@code -Avarde.severity.*} override is provided. */
    public Severity defaultSeverity() {
        return defaultSeverity;
    }

    /** Resolves a rule by kebab-case id, snake_case, {@code varde:<id>}, or enum name (case-insensitive). */
    public static @Nullable VardeRule parse(String raw) {
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        if (normalized.startsWith("varde:")) {
            normalized = normalized.substring("varde:".length());
        }
        String kebab = normalized.replace('_', '-');
        for (VardeRule rule : values()) {
            if (rule.id.equals(kebab) || rule.name().toLowerCase(Locale.ROOT).equals(normalized)) {
                return rule;
            }
        }
        return null;
    }
}
