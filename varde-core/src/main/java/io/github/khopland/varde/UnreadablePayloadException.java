package io.github.khopland.varde;

import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * This node could not decode a task's payload. While a deploy rolls out, old nodes claim what new ones push, so a task
 * that was pushed within the last hour waits for a node that can read it, without using up attempts. An older one counts
 * as failed, like after any other exception. Use {@link RetryPolicy#deadLetterAt} with this type to make such a task a
 * dead letter at once.
 */
public final class UnreadablePayloadException extends VardeException {

    private static final long serialVersionUID = 1L;

    private final @Nullable Diagnostic diagnostic;

    public UnreadablePayloadException(String message, Throwable cause) {
        super(message, cause);
        this.diagnostic = null;
    }

    public UnreadablePayloadException(Diagnostic diagnostic, Throwable cause) {
        super(Objects.requireNonNull(diagnostic, "diagnostic").renderPlain(), cause);
        this.diagnostic = diagnostic;
    }

    /** Structured diagnostic describing the decode failure, if available. */
    public @Nullable Diagnostic diagnostic() {
        return diagnostic;
    }
}
