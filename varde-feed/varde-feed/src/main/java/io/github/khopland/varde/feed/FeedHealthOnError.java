package io.github.khopland.varde.feed;

/**
 * How a failing partition of a feed affects aggregate health checks (such as Spring Boot Actuator's
 * {@code VardeFeedHealthIndicator}).
 */
public enum FeedHealthOnError {

    /** Any failing partition (past {@link FeedOptions#healthGracePeriod()}) marks health {@code DOWN}. */
    DOWN,

    /**
     * Failing partitions keep Actuator health {@code UP} with detail {@code degraded=true} (unless
     * another feed reports {@code DOWN}).
     */
    DEGRADED,

    /** Failing partitions are still reported in health details, but do not downgrade health from {@code UP}. */
    IGNORE
}
