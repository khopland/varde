package io.github.khopland.varde.steps;

import java.util.List;

import io.github.khopland.varde.VardeException;

/**
 * Thrown by {@link Pipeline.Builder#build()} or {@link Pipeline.FragmentBuilder#build()} when the
 * pipeline's declared step contracts contain wiring errors: unsatisfied requirements, misordered
 * steps, duplicate providers, or parallel read-write / write-write races.
 */
public final class PipelineValidationException extends VardeException {

    private final List<String> violations;

    public PipelineValidationException(List<String> violations) {
        super(formatMessage(violations));
        this.violations = List.copyOf(violations);
    }

    /** Every wiring violation found during validation, in discovery order. */
    public List<String> violations() {
        return violations;
    }

    private static String formatMessage(List<String> violations) {
        if (violations.size() == 1) {
            return "Invalid pipeline: " + violations.getFirst();
        }
        StringBuilder sb = new StringBuilder("Invalid pipeline (")
            .append(violations.size())
            .append(" violations):");
        for (String v : violations) {
            sb.append("\n  - ").append(v);
        }
        return sb.toString();
    }
}
