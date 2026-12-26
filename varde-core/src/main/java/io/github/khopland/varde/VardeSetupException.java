package io.github.khopland.varde;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Thrown when Varde can't start the way it is set up. Says what is wrong and what to do about it, which the Spring Boot
 * starter shows in place of a stack trace.
 */
public class VardeSetupException extends VardeException {

    private static final long serialVersionUID = 1L;

    private final String problem;
    private final String action;
    private final @Nullable Diagnostic diagnostic;

    public VardeSetupException(String problem, String action) {
        this(problem, action, null);
    }

    public VardeSetupException(String problem, String action, @Nullable Throwable cause) {
        super(problem + " " + action, cause);
        this.problem = Objects.requireNonNull(problem, "problem");
        this.action = Objects.requireNonNull(action, "action");
        this.diagnostic = null;
    }

    public VardeSetupException(Diagnostic diagnostic) {
        this(diagnostic, null);
    }

    public VardeSetupException(Diagnostic diagnostic, @Nullable Throwable cause) {
        super(Objects.requireNonNull(diagnostic, "diagnostic").renderPlain(), cause);
        this.diagnostic = diagnostic;
        this.problem = diagnostic.renderDescription(false);
        this.action = diagnostic.renderAction(false);
    }

    /** What is wrong. */
    public String problem() {
        return problem;
    }

    /** What to do about it. */
    public String action() {
        return action;
    }

    /** Structured diagnostic behind this setup failure, or {@code null} when constructed from plain text. */
    public @Nullable Diagnostic diagnostic() {
        return diagnostic;
    }
}
