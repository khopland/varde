package io.github.khopland.varde;

/** Thrown by {@link TopicAdmin#delete()} when the topic is still in use; nothing was changed. */
public final class TopicInUseException extends VardeException {

    private static final long serialVersionUID = 1L;

    public TopicInUseException(String message) {
        super(message);
    }
}
