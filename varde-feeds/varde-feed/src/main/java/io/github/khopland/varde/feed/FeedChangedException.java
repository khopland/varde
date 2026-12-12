package io.github.khopland.varde.feed;

/**
 * Signals that a partition or replay was paused, sought, reset, or cancelled while a page was in
 * flight. Configured as a non-counted retry on feed topics so the poll re-reads cleanly from the
 * updated cursor without consuming an error attempt.
 */
public final class FeedChangedException extends RuntimeException {

    public FeedChangedException(String message) {
        super(message);
    }
}
