package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** Where a {@link FeedSink} that is new to a {@link PublishedFeed} starts. It has no effect on one that has run before. */
@Experimental
public enum StartAt {

    /** With the oldest event retention has kept. */
    OLDEST,

    /** With the first event published after the sink is added. */
    LATEST
}
