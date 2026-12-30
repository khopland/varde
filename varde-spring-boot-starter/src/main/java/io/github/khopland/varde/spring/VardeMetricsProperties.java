package io.github.khopland.varde.spring;

import java.time.Duration;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Micrometer gauge configuration under {@code varde.metrics.*}. */
@ConfigurationProperties(prefix = "varde.metrics")
public class VardeMetricsProperties {
    private boolean queueGaugesEnabled = true;
    /** Only refresh queue/index gauges on the cluster leader worker pod; followers and producer-only pods skip DB queries. */
    private boolean queueGaugesLeaderOnly = true;
    private Duration queueRefreshInterval = Duration.ofSeconds(10);
    /** Minimum interval between index size/bloat catalog queries ({@code 0} disables index gauges). */
    private Duration indexRefreshInterval = Duration.ofMinutes(5);
    private Duration queueQueryTimeout = Duration.ofSeconds(5);
    private double queueBackoffFactor = 4.0;
    /** Upper bound for adaptive/failure backoff on queue gauge refreshes (defaults to 5m, or queue-refresh-interval if larger). */
    private @Nullable Duration queueMaxRefreshInterval;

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

    public double getQueueBackoffFactor() {
        return queueBackoffFactor;
    }

    public void setQueueBackoffFactor(double queueBackoffFactor) {
        if (!Double.isFinite(queueBackoffFactor) || queueBackoffFactor < 1.0) {
            throw new IllegalArgumentException("varde.metrics.queue-backoff-factor must be >= 1.0");
        }
        this.queueBackoffFactor = queueBackoffFactor;
    }

    public @Nullable Duration getQueueMaxRefreshInterval() {
        return queueMaxRefreshInterval;
    }

    public void setQueueMaxRefreshInterval(@Nullable Duration queueMaxRefreshInterval) {
        if (queueMaxRefreshInterval != null
            && (queueMaxRefreshInterval.isZero() || queueMaxRefreshInterval.isNegative())) {
            throw new IllegalArgumentException("varde.metrics.queue-max-refresh-interval must be > 0");
        }
        this.queueMaxRefreshInterval = queueMaxRefreshInterval;
    }
}
