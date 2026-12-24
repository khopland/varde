package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * Reading mode for a cursor-backed {@link Feed}.
 */
@Experimental
public enum FeedDirection {

    /** Reads forward from {@link io.github.khopland.varde.feed.source.CursorSource#beginning} indefinitely (default). */
    FORWARD,

    /**
     * Reads forward from {@link io.github.khopland.varde.feed.source.CursorSource#beginning} until
     * caught up ({@code !page.more()}) or {@link FeedHandler#stopWhen} matches, then marks each partition completed.
     */
    FORWARD_ONCE,

    /**
     * Continuously reads backward in newest-to-oldest bursts: the first burst scans from
     * {@link io.github.khopland.varde.feed.source.SeeksToLatest#latest} down to the beginning, and each
     * subsequent burst scans from the new {@code latest} down to the previous burst's high-water mark,
     * collapsing repeated updates per entity key within each burst when combined with
     * {@link DedupScope#RUN}. Requires a {@link io.github.khopland.varde.feed.source.ReverseCursorSource}.
     */
    BACKWARD,

    /**
     * Reads backward once from {@link io.github.khopland.varde.feed.source.SeeksToLatest#latest} until
     * reaching the beginning ({@code !page.more()}) or {@link FeedHandler#stopWhen} matches, then marks each
     * partition completed. Requires a {@link io.github.khopland.varde.feed.source.ReverseCursorSource}.
     */
    BACKWARD_ONCE,

    /**
     * Scans backward from {@link io.github.khopland.varde.feed.source.SeeksToLatest#latest} until
     * reaching the beginning or {@link FeedHandler#stopWhen} matches, then switches seamlessly to continuous
     * forward reading starting from the initial latest cursor. Requires a
     * {@link io.github.khopland.varde.feed.source.ReverseCursorSource}.
     */
    BACKWARD_THEN_FORWARD;

    /** True when the partition initializes at {@code latest} and starts by reading backward. */
    public boolean startsBackward() {
        return this == BACKWARD || this == BACKWARD_ONCE || this == BACKWARD_THEN_FORWARD;
    }

    /** True when the partition completes automatically once its single pass finishes. */
    public boolean isOneShot() {
        return this == FORWARD_ONCE || this == BACKWARD_ONCE;
    }
}
