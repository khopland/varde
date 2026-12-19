package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

import io.github.khopland.varde.feed.DedupScope;
import io.github.khopland.varde.feed.FeedHealthAction;
import io.github.khopland.varde.feed.PoisonPolicy;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/** Configuration properties for {@code varde-feed} under {@code varde.feed.*}. */
@ConfigurationProperties(prefix = "varde.feed")
public class VardeFeedProperties {
    private boolean enabled = true;
    private boolean autoStart = true;
    private @Nullable Boolean migrateSchema;
    private Duration keeperInterval = Duration.ofMinutes(1);
    private boolean startNewFeedsPaused = false;
    private final FeedOverride defaults = new FeedOverride();
    private final Map<String, FeedOverride> feeds = new LinkedHashMap<>();

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isAutoStart() {
        return autoStart;
    }

    public void setAutoStart(boolean autoStart) {
        this.autoStart = autoStart;
    }

    public @Nullable Boolean getMigrateSchema() {
        return migrateSchema;
    }

    public void setMigrateSchema(@Nullable Boolean migrateSchema) {
        this.migrateSchema = migrateSchema;
    }

    public boolean resolveMigrateSchema(boolean fallback) {
        return migrateSchema != null ? migrateSchema : fallback;
    }

    public Duration getKeeperInterval() {
        return keeperInterval;
    }

    public void setKeeperInterval(Duration keeperInterval) {
        this.keeperInterval = keeperInterval;
    }

    public boolean isStartNewFeedsPaused() {
        return startNewFeedsPaused;
    }

    public void setStartNewFeedsPaused(boolean startNewFeedsPaused) {
        this.startNewFeedsPaused = startNewFeedsPaused;
    }

    public FeedOverride getDefaults() {
        return defaults;
    }

    public Map<String, FeedOverride> getFeeds() {
        return feeds;
    }

    /** Per-feed option overrides under {@code varde.feed.defaults.*} and {@code varde.feed.feeds.<name>.*}. */
    public static final class FeedOverride {
        private @Nullable Integer pageSize;
        private @Nullable Duration pollInterval;
        private @Nullable Integer concurrency;
        private @Nullable PoisonPolicy poisonPolicy;
        private @Nullable Boolean startPaused;
        /** How long the deduplication keys of a feed are remembered after they were last seen. */
        private @Nullable Duration dedupRetention;
        /** Deduplication scope: {@code PERSISTENT} (default) or {@code RUN}. */
        private @Nullable DedupScope dedupScope;
        /** How failing partitions affect Actuator health: {@code DOWN} (default), {@code DEGRADED}, or {@code IGNORE}. */
        private @Nullable FeedHealthAction healthOnError;
        /** How long a partition may fail before affecting Actuator health. */
        private @Nullable Duration healthGracePeriod;
        /** Auto-pause a partition after this many consecutive poll failures ({@code 0} disables auto-pause). */
        private @Nullable Integer maxConsecutiveFailures;
        @NestedConfigurationProperty
        private final VardeProperties.RetryOverride retry = new VardeProperties.RetryOverride();
        /** How a paused feed or partition affects Actuator health reporting ({@code IGNORE}, {@code DEGRADED}, {@code DOWN}). */
        private @Nullable FeedHealthAction healthOnPause;
        /** How long a pause is tolerated before {@code healthOnPause} takes effect. */
        private @Nullable Duration pauseGracePeriod;

        public @Nullable Integer getPageSize() {
            return pageSize;
        }

        public void setPageSize(@Nullable Integer pageSize) {
            this.pageSize = pageSize;
        }

        public @Nullable Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(@Nullable Duration pollInterval) {
            this.pollInterval = pollInterval;
        }

        public @Nullable Integer getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(@Nullable Integer concurrency) {
            this.concurrency = concurrency;
        }

        public @Nullable PoisonPolicy getPoisonPolicy() {
            return poisonPolicy;
        }

        public void setPoisonPolicy(@Nullable PoisonPolicy poisonPolicy) {
            this.poisonPolicy = poisonPolicy;
        }

        public @Nullable Boolean getStartPaused() {
            return startPaused;
        }

        public void setStartPaused(@Nullable Boolean startPaused) {
            this.startPaused = startPaused;
        }

        public @Nullable Duration getDedupRetention() {
            return dedupRetention;
        }

        public void setDedupRetention(@Nullable Duration dedupRetention) {
            this.dedupRetention = dedupRetention;
        }

        public @Nullable DedupScope getDedupScope() {
            return dedupScope;
        }

        public void setDedupScope(@Nullable DedupScope dedupScope) {
            this.dedupScope = dedupScope;
        }

        public @Nullable FeedHealthAction getHealthOnError() {
            return healthOnError;
        }

        public void setHealthOnError(@Nullable FeedHealthAction healthOnError) {
            this.healthOnError = healthOnError;
        }

        public @Nullable Duration getHealthGracePeriod() {
            return healthGracePeriod;
        }

        public void setHealthGracePeriod(@Nullable Duration healthGracePeriod) {
            this.healthGracePeriod = healthGracePeriod;
        }

        public @Nullable Integer getMaxConsecutiveFailures() {
            return maxConsecutiveFailures;
        }

        public void setMaxConsecutiveFailures(@Nullable Integer maxConsecutiveFailures) {
            this.maxConsecutiveFailures = maxConsecutiveFailures;
        }

        public VardeProperties.RetryOverride getRetry() {
            return retry;
        }

        public @Nullable FeedHealthAction getHealthOnPause() {
            return healthOnPause;
        }

        public void setHealthOnPause(@Nullable FeedHealthAction healthOnPause) {
            this.healthOnPause = healthOnPause;
        }

        public @Nullable Duration getPauseGracePeriod() {
            return pauseGracePeriod;
        }

        public void setPauseGracePeriod(@Nullable Duration pauseGracePeriod) {
            this.pauseGracePeriod = pauseGracePeriod;
        }
    }
}
