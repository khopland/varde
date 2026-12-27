package io.github.khopland.varde.ratelimit;

import io.github.khopland.varde.VardeException;

/**
 * Thrown by {@link RateLimitAdmin#set} or {@link RateLimitAdmin#clear} when {@code expectedRevision} does not match
 * the revision currently stored in {@code varde.rate_limit_override}.
 */
public final class RateLimitConflictException extends VardeException {

    private final String topic;
    private final long actualRevision;
    private final long expectedRevision;

    public RateLimitConflictException(String topic, long actualRevision, long expectedRevision) {
        super("Rate limit override for topic '" + topic + "' has revision " + actualRevision
            + ", expected " + expectedRevision);
        this.topic = topic;
        this.actualRevision = actualRevision;
        this.expectedRevision = expectedRevision;
    }

    public String topic() {
        return topic;
    }

    /** Current revision in the database, or {@code 0} if no override exists. */
    public long actualRevision() {
        return actualRevision;
    }

    public long expectedRevision() {
        return expectedRevision;
    }
}
