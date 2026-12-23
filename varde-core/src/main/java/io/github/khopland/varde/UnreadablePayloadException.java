package io.github.khopland.varde;

/**
 * This node could not decode a task's payload. While a deploy rolls out, old nodes claim what new ones push, so a task
 * that was pushed within the last hour waits for a node that can read it, without using up attempts. An older one counts
 * as failed, like after any other exception. Use {@link RetryPolicy#deadLetterAt} with this type to make such a task a
 * dead letter at once.
 */
public final class UnreadablePayloadException extends VardeException {

    private static final long serialVersionUID = 1L;

    public UnreadablePayloadException(String message, Throwable cause) {
        super(message, cause);
    }
}
