package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Thrown when an operation names a feed that this {@link VardeFeeds} does not run. It is an
 * {@link IllegalArgumentException}, so callers that catch that still do; the admin REST controller answers it with
 * {@code 404 Not Found}.
 */
@Experimental
public final class UnknownFeedException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final String feedName;

    public UnknownFeedException(String feedName) {
        super("Unknown feed: '" + feedName + "'");
        this.feedName = feedName;
    }

    /** The name that matched no feed. */
    public String feedName() {
        return feedName;
    }
}
