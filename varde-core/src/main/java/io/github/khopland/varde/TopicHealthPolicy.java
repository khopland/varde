package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Optional per-topic SLA health thresholds evaluated by {@link Varde#health()}.
 *
 * <p>When any configured threshold is breached, {@link VardeHealth#status()} becomes
 * {@link VardeHealth.Status#DEGRADED} and {@link VardeHealth#topicIssues()} explains why:
 * <ul>
 *   <li>{@code maxFailureRate}: maximum allowed fraction of failing tasks in {@code [0.0, 1.0)}.
 *       Evaluated over {@code failureWindow} once at least {@code minSamples} succeeded + failing
 *       outcomes are observed.</li>
 *   <li>{@code maxIdleTime}: maximum allowed age of the oldest ready task in {@code varde.run_queue}.
 *       When a topic has ready tasks older than this duration, it is reported as stalled.</li>
 *   <li>{@code maxQueueSize}: maximum allowed number of live tasks in {@code varde.run_queue} for the topic
 *       ({@code ready + active + scheduled + suspended}).</li>
 * </ul>
 *
 * <p>Health policies are local to the node evaluating {@link Varde#health()} and are not stored in
 * {@code varde.topic}, so changing them never causes rolling-deploy configuration drift.
 */
public record TopicHealthPolicy(
    @Nullable Double maxFailureRate,
    @Nullable Duration maxIdleTime,
    Duration failureWindow,
    long minSamples,
    @Nullable Long maxQueueSize
) {

    public static final Duration DEFAULT_FAILURE_WINDOW = Duration.ofMinutes(15);
    public static final long DEFAULT_MIN_SAMPLES = 1L;

    public TopicHealthPolicy {
        Objects.requireNonNull(failureWindow, "failureWindow");
        if (maxFailureRate == null && maxIdleTime == null && maxQueueSize == null) {
            throw new IllegalArgumentException(
                "At least one of maxFailureRate, maxIdleTime, or maxQueueSize must be set");
        }
        if (maxFailureRate != null && (!Double.isFinite(maxFailureRate) || maxFailureRate < 0.0 || maxFailureRate >= 1.0)) {
            throw new IllegalArgumentException("maxFailureRate must be in [0.0, 1.0), got " + maxFailureRate);
        }
        if (maxIdleTime != null && (maxIdleTime.isZero() || maxIdleTime.isNegative())) {
            throw new IllegalArgumentException("maxIdleTime must be > 0, got " + maxIdleTime);
        }
        if (failureWindow.isZero() || failureWindow.isNegative()) {
            throw new IllegalArgumentException("failureWindow must be > 0, got " + failureWindow);
        }
        if (minSamples < 1L) {
            throw new IllegalArgumentException("minSamples must be >= 1, got " + minSamples);
        }
        if (maxQueueSize != null && maxQueueSize < 0L) {
            throw new IllegalArgumentException("maxQueueSize must be >= 0, got " + maxQueueSize);
        }
    }

    public TopicHealthPolicy(
        @Nullable Double maxFailureRate,
        @Nullable Duration maxIdleTime,
        Duration failureWindow,
        long minSamples
    ) {
        this(maxFailureRate, maxIdleTime, failureWindow, minSamples, null);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Convenience policy checking only maximum acceptable failure rate. */
    public static TopicHealthPolicy maxFailureRate(double maxFailureRate) {
        return builder().maxFailureRate(maxFailureRate).build();
    }

    /** Convenience policy checking only maximum acceptable idle time of the oldest ready task. */
    public static TopicHealthPolicy maxIdleTime(Duration maxIdleTime) {
        return builder().maxIdleTime(maxIdleTime).build();
    }

    /** Convenience policy checking only maximum acceptable live queue size ({@code ready + active + scheduled + suspended}). */
    public static TopicHealthPolicy maxQueueSize(long maxQueueSize) {
        return builder().maxQueueSize(maxQueueSize).build();
    }

    /** Returns a builder pre-filled with this policy's values. */
    public Builder toBuilder() {
        Builder b = new Builder()
            .failureWindow(failureWindow)
            .minSamples(minSamples);
        if (maxFailureRate != null) {
            b.maxFailureRate(maxFailureRate);
        }
        if (maxIdleTime != null) {
            b.maxIdleTime(maxIdleTime);
        }
        if (maxQueueSize != null) {
            b.maxQueueSize(maxQueueSize);
        }
        return b;
    }

    public static final class Builder {
        private @Nullable Double maxFailureRate;
        private @Nullable Duration maxIdleTime;
        private Duration failureWindow = DEFAULT_FAILURE_WINDOW;
        private long minSamples = DEFAULT_MIN_SAMPLES;
        private @Nullable Long maxQueueSize;

        /** Maximum acceptable failure rate in {@code [0.0, 1.0)} (breached when observed rate is strictly greater). */
        public Builder maxFailureRate(double maxFailureRate) {
            this.maxFailureRate = maxFailureRate;
            return this;
        }

        /** Maximum acceptable wait time for the oldest ready task in the topic before reporting a stall. */
        public Builder maxIdleTime(Duration maxIdleTime) {
            this.maxIdleTime = Objects.requireNonNull(maxIdleTime, "maxIdleTime");
            return this;
        }

        /** Rolling lookback window used when computing the failure rate (default 15 minutes). */
        public Builder failureWindow(Duration failureWindow) {
            this.failureWindow = Objects.requireNonNull(failureWindow, "failureWindow");
            return this;
        }

        /** Minimum number of observed succeeded + failing tasks before failure rate is evaluated (default 1). */
        public Builder minSamples(long minSamples) {
            this.minSamples = minSamples;
            return this;
        }

        /**
         * Maximum acceptable live queue size ({@code ready + active + scheduled + suspended} in
         * {@code varde.run_queue}); breached when observed queue depth is strictly greater.
         */
        public Builder maxQueueSize(long maxQueueSize) {
            this.maxQueueSize = maxQueueSize;
            return this;
        }

        public TopicHealthPolicy build() {
            return new TopicHealthPolicy(maxFailureRate, maxIdleTime, failureWindow, minSamples, maxQueueSize);
        }
    }
}
