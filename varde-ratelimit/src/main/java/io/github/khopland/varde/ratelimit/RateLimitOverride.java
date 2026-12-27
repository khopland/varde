package io.github.khopland.varde.ratelimit;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * One persisted live rate-limit override from {@code varde.rate_limit_override}.
 *
 * @param topic     topic name (or shared {@link RateLimit#name()})
 * @param permits   tasks allowed per {@code per} across the cluster
 * @param per       period for {@code permits}
 * @param burst     maximum tokens in the bucket
 * @param updatedAt when the override was last written
 * @param updatedBy optional operator name
 * @param revision  positive monotonic revision incremented on each write, used for optimistic concurrency
 */
public record RateLimitOverride(
    String topic,
    int permits,
    Duration per,
    int burst,
    Instant updatedAt,
    @Nullable String updatedBy,
    long revision
) {
    /** The longest {@link #per()} an override may have: what fits in a {@code long} of nanoseconds (~292 years). */
    public static final Duration MAX_PER = Duration.ofNanos(Long.MAX_VALUE);

    public RateLimitOverride {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(per, "per");
        Objects.requireNonNull(updatedAt, "updatedAt");
    }
}
