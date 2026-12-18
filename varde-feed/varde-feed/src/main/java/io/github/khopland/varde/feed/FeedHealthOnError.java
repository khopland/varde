package io.github.khopland.varde.feed;

/**
 * How a failing partition of a feed affects aggregate health checks (such as Spring Boot Actuator's
 * {@code VardeFeedHealthIndicator}).
 */
public enum FeedHealthOnError {

    /** Any failing partition (past {@link FeedOptions#healthGracePeriod()}) marks health {@code DOWN}. */
    DOWN,

    /** Failing partitions mark health {@code DEGRADED} (unless another feed reports {@code DOWN}). */
    DEGRADED,

    /** Failing partitions are still reported in health details, but do not downgrade health from {@code UP}. */
    IGNORE
}
