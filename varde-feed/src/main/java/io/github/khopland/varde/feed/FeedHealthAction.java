package io.github.khopland.varde.feed;

import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * How a feed's trouble affects aggregate health checks such as Spring Boot Actuator's
 * {@code VardeFeedHealthIndicator}. {@link FeedOptions#healthOnError()} applies it to failing partitions once
 * {@link FeedOptions#healthGracePeriod()} has passed, and {@link FeedOptions#healthOnPause()} to a paused feed or
 * unfinished paused partition once {@link FeedOptions#pauseGracePeriod()} has passed.
 */
@Experimental
public enum FeedHealthAction {

    /** Reports {@code DOWN}. */
    DOWN,

    /** Keeps health {@code UP} with detail {@code degraded=true}, unless another feed reports {@code DOWN}. */
    DEGRADED,

    /** Shows the feed in the health details without changing the status. */
    IGNORE
}
