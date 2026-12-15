package io.github.khopland.varde;

import java.time.Duration;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Optional per-topic health thresholds evaluated by {@link Varde#health()}.
 *
 * <p>Any configured threshold that is breached marks the topic and the node's {@link VardeHealth.Status}
 * as {@link VardeHealth.Status#DEGRADED} with a human-readable violation entry in
 * {@link VardeHealth#topicHealth()}. Unset ({@code null}) thresholds are not evaluated.
 *
 * @param maxReadyAge    maximum allowed age of the oldest ready task before reporting lag
 * @param maxBacklog     maximum allowed queued tasks ({@code ready + active + scheduled})
 * @param maxFailureRate maximum allowed failed-attempt ratio ({@code 0.0..1.0}) within {@code failureWindow}
 * @param failureWindow  lookback window for {@code maxFailureRate} (default 15 minutes)
 * @param minSampleSize  minimum attempts ({@code succeeded + failed}) in {@code failureWindow} before
 *                       {@code maxFailureRate} is evaluated (default 10)
 * @param maxIdleTime    maximum allowed duration since the topic's last completed task
 */
public record TopicHealthThresholds(
    @Nullable Duration maxReadyAge,
    @Nullable Long maxBacklog,
    @Nullable Double maxFailureRate,
    Duration failureWindow,
    int minSampleSize,
    @Nullable Duration maxIdleTime
) {

    public static final Duration DEFAULT_FAILURE_WINDOW = Duration.ofMinutes(15);
    public static final int DEFAULT_MIN_SAMPLE_SIZE = 10;

    private static final TopicHealthThresholds NONE = new TopicHealthThresholds(
        null, null, null, DEFAULT_FAILURE_WINDOW, DEFAULT_MIN_SAMPLE_SIZE, null
    );

    public TopicHealthThresholds {
        Objects.requireNonNull(failureWindow, "failureWindow");
        if (failureWindow.isZero() || failureWindow.isNegative()) {
            throw new IllegalArgumentException("failureWindow must be > 0");
        }
        if (minSampleSize < 1) {
            throw new IllegalArgumentException("minSampleSize must be >= 1");
        }
        if (maxReadyAge != null && (maxReadyAge.isZero() || maxReadyAge.isNegative())) {
            throw new IllegalArgumentException("maxReadyAge must be > 0");
        }
        if (maxBacklog != null && maxBacklog < 0) {
            throw new IllegalArgumentException("maxBacklog must be >= 0");
        }
        if (maxFailureRate != null && (maxFailureRate < 0.0 || maxFailureRate > 1.0 || Double.isNaN(maxFailureRate))) {
            throw new IllegalArgumentException("maxFailureRate must be in [0.0, 1.0]");
        }
        if (maxIdleTime != null && (maxIdleTime.isZero() || maxIdleTime.isNegative())) {
            throw new IllegalArgumentException("maxIdleTime must be > 0");
        }
    }

    /** Returns an empty threshold set (no health thresholds configured). */
    public static TopicHealthThresholds none() {
        return NONE;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** True if at least one threshold is configured. */
    public boolean isConfigured() {
        return maxReadyAge != null || maxBacklog != null || maxFailureRate != null || maxIdleTime != null;
    }

    public Builder toBuilder() {
        return new Builder()
            .maxReadyAge(maxReadyAge)
            .maxBacklog(maxBacklog)
            .maxFailureRate(maxFailureRate)
            .failureWindow(failureWindow)
            .minSampleSize(minSampleSize)
            .maxIdleTime(maxIdleTime);
    }

    public static final class Builder {
        private @Nullable Duration maxReadyAge;
        private @Nullable Long maxBacklog;
        private @Nullable Double maxFailureRate;
        private Duration failureWindow = DEFAULT_FAILURE_WINDOW;
        private int minSampleSize = DEFAULT_MIN_SAMPLE_SIZE;
        private @Nullable Duration maxIdleTime;

        public Builder maxReadyAge(@Nullable Duration maxReadyAge) {
            this.maxReadyAge = maxReadyAge;
            return this;
        }

        public Builder maxBacklog(@Nullable Long maxBacklog) {
            this.maxBacklog = maxBacklog;
            return this;
        }

        public Builder maxFailureRate(@Nullable Double maxFailureRate) {
            this.maxFailureRate = maxFailureRate;
            return this;
        }

        public Builder failureWindow(Duration failureWindow) {
            this.failureWindow = Objects.requireNonNull(failureWindow, "failureWindow");
            return this;
        }

        public Builder minSampleSize(int minSampleSize) {
            this.minSampleSize = minSampleSize;
            return this;
        }

        public Builder maxIdleTime(@Nullable Duration maxIdleTime) {
            this.maxIdleTime = maxIdleTime;
            return this;
        }

        public TopicHealthThresholds build() {
            return new TopicHealthThresholds(
                maxReadyAge, maxBacklog, maxFailureRate, failureWindow, minSampleSize, maxIdleTime
            );
        }
    }
}
