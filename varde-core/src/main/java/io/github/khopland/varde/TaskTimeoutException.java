package io.github.khopland.varde;

import java.time.Duration;

import org.jspecify.annotations.Nullable;

/**
 * A handler ran past its {@link TopicOptions#executionTimeout() execution timeout} or its
 * {@link TopicOptions#batchDeadline() batch deadline}, so its virtual thread was interrupted. The attempt counts as failed,
 * and the topic's {@link RetryPolicy} decides what comes of it, like after any other exception: use
 * {@link RetryPolicy#deadLetterAt} with this type to make such a task a dead letter at once.
 */
public final class TaskTimeoutException extends VardeException {

    private static final long serialVersionUID = 1L;

    private final Duration limit;
    private final boolean executionTimeout;

    public TaskTimeoutException(String message, Duration limit, boolean executionTimeout, @Nullable Throwable cause) {
        super(message, cause);
        this.limit = limit;
        this.executionTimeout = executionTimeout;
    }

    /** The limit that passed. */
    public Duration limit() {
        return limit;
    }

    /** True if the topic's execution timeout passed, false if its (possibly extended) batch deadline did. */
    public boolean isExecutionTimeout() {
        return executionTimeout;
    }
}
