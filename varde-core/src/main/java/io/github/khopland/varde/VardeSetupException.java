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

    public VardeSetupException(String problem, String action) {
        this(problem, action, null);
    }

    public VardeSetupException(String problem, String action, @Nullable Throwable cause) {
        super(problem + " " + action, cause);
        this.problem = Objects.requireNonNull(problem, "problem");
        this.action = Objects.requireNonNull(action, "action");
    }

    /** What is wrong. */
    public String problem() {
        return problem;
    }

    /** What to do about it. */
    public String action() {
        return action;
    }
}
