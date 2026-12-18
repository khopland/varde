package io.github.khopland.varde.feed;

/**
 * Controls how a paused feed or non-completed paused partition affects Actuator health reporting
 * once {@link FeedOptions#pauseGracePeriod()} has elapsed.
 *
 * <p>Defaults to {@link #IGNORE} so intentional operational pauses do not alert unless opted in.
 */
public enum FeedHealthOnPause {
    /** Paused feed or partition does not affect health status (default). */
    IGNORE,
    /** Reports {@code UP} with {@code degraded: true} once the pause outlasts the grace period. */
    DEGRADED,
    /** Reports {@code DOWN} once the pause outlasts the grace period. */
    DOWN
}
