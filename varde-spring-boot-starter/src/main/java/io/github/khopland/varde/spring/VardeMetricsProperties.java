package io.github.khopland.varde.spring;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Micrometer gauge configuration under {@code varde.metrics.*}. */
@ConfigurationProperties(prefix = "varde.metrics")
public class VardeMetricsProperties {
    private boolean queueGaugesEnabled = true;
    /** One node asks the database for all; the gauges of the others are {@code NaN}. */
    private boolean queueGaugesLeaderOnly = true;
    private Duration queueRefreshInterval = Duration.ofSeconds(10);
    /** Minimum interval between index size/bloat catalog queries ({@code 0} disables index gauges). */
    private Duration indexRefreshInterval = Duration.ofMinutes(5);
    private Duration queueQueryTimeout = Duration.ofSeconds(5);

    public boolean isQueueGaugesEnabled() {
        return queueGaugesEnabled;
    }

    public void setQueueGaugesEnabled(boolean queueGaugesEnabled) {
        this.queueGaugesEnabled = queueGaugesEnabled;
    }

    public boolean isQueueGaugesLeaderOnly() {
        return queueGaugesLeaderOnly;
    }

    public void setQueueGaugesLeaderOnly(boolean queueGaugesLeaderOnly) {
        this.queueGaugesLeaderOnly = queueGaugesLeaderOnly;
    }

    public Duration getQueueRefreshInterval() {
        return queueRefreshInterval;
    }

    public void setQueueRefreshInterval(Duration queueRefreshInterval) {
        if (queueRefreshInterval.isZero() || queueRefreshInterval.isNegative()) {
            throw new IllegalArgumentException("varde.metrics.queue-refresh-interval must be > 0");
        }
        this.queueRefreshInterval = queueRefreshInterval;
    }

    public Duration getIndexRefreshInterval() {
        return indexRefreshInterval;
    }

    public void setIndexRefreshInterval(Duration indexRefreshInterval) {
        if (indexRefreshInterval.isNegative()) {
            throw new IllegalArgumentException("varde.metrics.index-refresh-interval must be >= 0");
        }
        this.indexRefreshInterval = indexRefreshInterval;
    }

    public Duration getQueueQueryTimeout() {
        return queueQueryTimeout;
    }

    public void setQueueQueryTimeout(Duration queueQueryTimeout) {
        if (queueQueryTimeout.isNegative()) {
            throw new IllegalArgumentException("varde.metrics.queue-query-timeout must be >= 0");
        }
        this.queueQueryTimeout = queueQueryTimeout;
    }
}
