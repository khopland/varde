package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHealthThresholds;
import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties under {@code varde.*}.
 */
@ConfigurationProperties(prefix = "varde")
public class VardeProperties {

    private boolean enabled = true;
    private boolean autoStart = true;
    private @Nullable String nodeName;
    private boolean migrateSchema = true;
    private String schema = "varde";
    private boolean managePartitions = true;
    /** How often to rebuild bloated run_queue indexes concurrently (0 disables). Needs manage-partitions. */
    private Duration reindexInterval = Duration.ofDays(1);
    /** Estimated dead-space fraction (0..1) at which an index of at least 8 MiB is rebuilt. */
    private double reindexBloatThreshold = 0.3;
    private boolean listenNotifications = true;
    private Duration heartbeatInterval = Duration.ofSeconds(5);
    private Duration nodeLease = Duration.ofSeconds(30);
    private Duration nodeRetention = Duration.ofDays(7);
    private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
    private int maxDbInFlight = 16;
    private int maxPayloadBytes = 0;
    private boolean dedicatedHeartbeatPool = true;
    private List<String> mdcHeaders = new ArrayList<>();
    private final Processing processing = new Processing();
    private final Map<String, TopicOverride> topics = new LinkedHashMap<>();
    private final Metrics metrics = new Metrics();
    private final Ui ui = new Ui();
    private final Admin admin = new Admin();
    private final Recurring recurring = new Recurring();
    private final Feed feed = new Feed();
    private final Flow flow = new Flow();

    public boolean isDedicatedHeartbeatPool() {
        return dedicatedHeartbeatPool;
    }

    public void setDedicatedHeartbeatPool(boolean dedicatedHeartbeatPool) {
        this.dedicatedHeartbeatPool = dedicatedHeartbeatPool;
    }

    public List<String> getMdcHeaders() {
        return mdcHeaders;
    }

    public void setMdcHeaders(List<String> mdcHeaders) {
        this.mdcHeaders = mdcHeaders != null ? new ArrayList<>(mdcHeaders) : new ArrayList<>();
    }

    public Processing getProcessing() {
        return processing;
    }

    public Map<String, TopicOverride> getTopics() {
        return topics;
    }

    public Metrics getMetrics() {
        return metrics;
    }

    public Ui getUi() {
        return ui;
    }

    public Admin getAdmin() {
        return admin;
    }

    public Recurring getRecurring() {
        return recurring;
    }

    public Feed getFeed() {
        return feed;
    }

    public Flow getFlow() {
        return flow;
    }

    /** Spring MVC admin HTTP endpoint configuration under {@code varde.admin.*}. */
    public static final class Admin {
        /** Opt-in: mount {@link VardeAdminController} on the app's own Spring MVC dispatcher. */
        private boolean enabled = false;
        /** Base path for the Spring MVC admin controller (default {@code /varde/admin}). */
        private String path = "/varde/admin";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getPath() {
            return path;
        }

        public void setPath(String path) {
            this.path = path;
        }
    }

    /** Configuration properties for {@code varde-flow} under {@code varde.flow.*}. */
    public static final class Flow {
        private boolean enabled = true;
        private @Nullable Boolean migrateSchema;
        private Duration orphanedCheckpointRetention = Duration.ofDays(7);
        private Duration checkpointPruneInterval = Duration.ofHours(1);
        private Duration runPruneInterval = Duration.ofHours(1);

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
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

        public Duration getOrphanedCheckpointRetention() {
            return orphanedCheckpointRetention;
        }

        public void setOrphanedCheckpointRetention(Duration orphanedCheckpointRetention) {
            this.orphanedCheckpointRetention = orphanedCheckpointRetention;
        }

        public Duration getCheckpointPruneInterval() {
            return checkpointPruneInterval;
        }

        public void setCheckpointPruneInterval(Duration checkpointPruneInterval) {
            this.checkpointPruneInterval = checkpointPruneInterval;
        }

        public Duration getRunPruneInterval() {
            return runPruneInterval;
        }

        public void setRunPruneInterval(Duration runPruneInterval) {
            this.runPruneInterval = runPruneInterval;
        }
    }

    /** Configuration properties for {@code varde-feed} under {@code varde.feed.*}. */
    public static final class Feed {
        private boolean enabled = true;
        private boolean autoStart = true;
        private @Nullable Boolean migrateSchema;
        private Duration keeperInterval = Duration.ofMinutes(1);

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
    }

    /** Controls which registered topics this node actively processes (push-only and include/exclude routing). */
    public static final class Processing {
        private boolean enabled = true;
        private List<String> include = new ArrayList<>();
        private List<String> exclude = new ArrayList<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public List<String> getInclude() {
            return include;
        }

        public void setInclude(List<String> include) {
            this.include = include != null ? new ArrayList<>(include) : new ArrayList<>();
        }

        public List<String> getExclude() {
            return exclude;
        }

        public void setExclude(List<String> exclude) {
            this.exclude = exclude != null ? new ArrayList<>(exclude) : new ArrayList<>();
        }
    }

    /** Environment-specific per-topic option overrides under {@code varde.topics.<name>.*}. */
    public static final class TopicOverride {
        private @Nullable Ordering ordering;
        private @Nullable Boolean blockLaneOnDeadLetter;
        private @Nullable Integer concurrency;
        private @Nullable Integer batchSize;
        private @Nullable Duration pollInterval;
        private @Nullable Duration listeningPollInterval;
        private @Nullable Duration batchDeadline;
        private @Nullable Integer settingsVersion;
        private final RetryOverride retry = new RetryOverride();
        private final RetentionOverride retention = new RetentionOverride();
        private final HealthOverride health = new HealthOverride();

        public @Nullable Ordering getOrdering() {
            return ordering;
        }

        public void setOrdering(@Nullable Ordering ordering) {
            this.ordering = ordering;
        }

        public @Nullable Boolean getBlockLaneOnDeadLetter() {
            return blockLaneOnDeadLetter;
        }

        public void setBlockLaneOnDeadLetter(@Nullable Boolean blockLaneOnDeadLetter) {
            this.blockLaneOnDeadLetter = blockLaneOnDeadLetter;
        }

        public @Nullable Integer getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(@Nullable Integer concurrency) {
            this.concurrency = concurrency;
        }

        public @Nullable Integer getBatchSize() {
            return batchSize;
        }

        public void setBatchSize(@Nullable Integer batchSize) {
            this.batchSize = batchSize;
        }

        public @Nullable Duration getPollInterval() {
            return pollInterval;
        }

        public void setPollInterval(@Nullable Duration pollInterval) {
            this.pollInterval = pollInterval;
        }

        public @Nullable Duration getListeningPollInterval() {
            return listeningPollInterval;
        }

        public void setListeningPollInterval(@Nullable Duration listeningPollInterval) {
            this.listeningPollInterval = listeningPollInterval;
        }

        public @Nullable Duration getBatchDeadline() {
            return batchDeadline;
        }

        public void setBatchDeadline(@Nullable Duration batchDeadline) {
            this.batchDeadline = batchDeadline;
        }

        public @Nullable Integer getSettingsVersion() {
            return settingsVersion;
        }

        public void setSettingsVersion(@Nullable Integer settingsVersion) {
            this.settingsVersion = settingsVersion;
        }

        public RetryOverride getRetry() {
            return retry;
        }

        public RetentionOverride getRetention() {
            return retention;
        }

        public HealthOverride getHealth() {
            return health;
        }

        TopicOptions applyTo(TopicOptions base) {
            TopicOptions.Builder b = base.toBuilder()
                .retryPolicy(retry.applyTo(base.retryPolicy()))
                .retention(retention.applyTo(base.retention()))
                .healthThresholds(health.applyTo(base.healthThresholds()));
            if (ordering != null) {
                b.ordering(ordering);
            }
            if (blockLaneOnDeadLetter != null) {
                b.blockLaneOnDeadLetter(blockLaneOnDeadLetter);
            }
            if (concurrency != null) {
                b.concurrency(concurrency);
            }
            if (batchSize != null) {
                b.batchSize(batchSize);
            }
            if (pollInterval != null) {
                b.pollInterval(pollInterval);
            }
            if (settingsVersion != null) {
                b.settingsVersion(settingsVersion);
            }
            if (batchDeadline != null) {
                b.batchDeadline(batchDeadline);
            }
            if (listeningPollInterval != null) {
                b.listeningPollInterval(listeningPollInterval);
            }
            return b.build();
        }
    }

    /**
     * Per-topic health threshold overrides under {@code varde.topics.<name>.health.*}.
     */
    public static final class HealthOverride {
        private @Nullable Duration maxReadyAge;
        private @Nullable Long maxBacklog;
        private @Nullable Double maxFailureRate;
        private @Nullable Duration failureWindow;
        private @Nullable Integer minSampleSize;
        private @Nullable Duration maxIdleTime;

        public @Nullable Duration getMaxReadyAge() {
            return maxReadyAge;
        }

        public void setMaxReadyAge(@Nullable Duration maxReadyAge) {
            this.maxReadyAge = maxReadyAge;
        }

        public @Nullable Long getMaxBacklog() {
            return maxBacklog;
        }

        public void setMaxBacklog(@Nullable Long maxBacklog) {
            this.maxBacklog = maxBacklog;
        }

        public @Nullable Double getMaxFailureRate() {
            return maxFailureRate;
        }

        public void setMaxFailureRate(@Nullable Double maxFailureRate) {
            this.maxFailureRate = maxFailureRate;
        }

        public @Nullable Duration getFailureWindow() {
            return failureWindow;
        }

        public void setFailureWindow(@Nullable Duration failureWindow) {
            this.failureWindow = failureWindow;
        }

        public @Nullable Integer getMinSampleSize() {
            return minSampleSize;
        }

        public void setMinSampleSize(@Nullable Integer minSampleSize) {
            this.minSampleSize = minSampleSize;
        }

        public @Nullable Duration getMaxIdleTime() {
            return maxIdleTime;
        }

        public void setMaxIdleTime(@Nullable Duration maxIdleTime) {
            this.maxIdleTime = maxIdleTime;
        }

        TopicHealthThresholds applyTo(TopicHealthThresholds base) {
            TopicHealthThresholds.Builder b = base.toBuilder();
            if (maxReadyAge != null) {
                b.maxReadyAge(maxReadyAge);
            }
            if (maxBacklog != null) {
                b.maxBacklog(maxBacklog);
            }
            if (maxFailureRate != null) {
                b.maxFailureRate(maxFailureRate);
            }
            if (failureWindow != null) {
                b.failureWindow(failureWindow);
            }
            if (minSampleSize != null) {
                b.minSampleSize(minSampleSize);
            }
            if (maxIdleTime != null) {
                b.maxIdleTime(maxIdleTime);
            }
            return b.build();
        }
    }

    /**
     * Per-topic retention overrides under {@code varde.topics.<name>.retention.*} (whole days, e.g. {@code 14d}).
     * Unset values keep the topic's code-defined retention. {@code dead-letters} deletes dead letters that long
     * after they died; leave it unset to keep them until revived or discarded.
     */
    public static final class RetentionOverride {
        private @Nullable Duration succeeded;
        private @Nullable Duration filtered;
        private @Nullable Duration cancelled;
        private @Nullable Duration expired;
        private @Nullable Duration discarded;
        private @Nullable Duration deadLetters;

        public @Nullable Duration getSucceeded() {
            return succeeded;
        }

        public void setSucceeded(@Nullable Duration succeeded) {
            this.succeeded = succeeded;
        }

        public @Nullable Duration getFiltered() {
            return filtered;
        }

        public void setFiltered(@Nullable Duration filtered) {
            this.filtered = filtered;
        }

        public @Nullable Duration getCancelled() {
            return cancelled;
        }

        public void setCancelled(@Nullable Duration cancelled) {
            this.cancelled = cancelled;
        }

        public @Nullable Duration getExpired() {
            return expired;
        }

        public void setExpired(@Nullable Duration expired) {
            this.expired = expired;
        }

        public @Nullable Duration getDiscarded() {
            return discarded;
        }

        public void setDiscarded(@Nullable Duration discarded) {
            this.discarded = discarded;
        }

        public @Nullable Duration getDeadLetters() {
            return deadLetters;
        }

        public void setDeadLetters(@Nullable Duration deadLetters) {
            this.deadLetters = deadLetters;
        }

        Retention applyTo(Retention base) {
            Retention r = base;
            if (succeeded != null) {
                r = r.withSucceeded(succeeded);
            }
            if (filtered != null) {
                r = r.withFiltered(filtered);
            }
            if (cancelled != null) {
                r = r.withCancelled(cancelled);
            }
            if (expired != null) {
                r = r.withExpired(expired);
            }
            if (discarded != null) {
                r = r.withDiscarded(discarded);
            }
            if (deadLetters != null) {
                r = r.withDeadLetters(deadLetters);
            }
            return r;
        }
    }

    /** Per-topic retry overrides under {@code varde.topics.<name>.retry.*}; preserves Java exception classifiers. */
    public static final class RetryOverride {
        private @Nullable Duration initialDelay;
        private @Nullable Duration maxDelay;
        private @Nullable Double multiplier;
        private @Nullable Double jitter;
        private @Nullable Integer maxAttempts;
        private @Nullable Duration budget;
        private @Nullable Boolean forever;

        public @Nullable Duration getInitialDelay() {
            return initialDelay;
        }

        public void setInitialDelay(@Nullable Duration initialDelay) {
            this.initialDelay = initialDelay;
        }

        public @Nullable Duration getMaxDelay() {
            return maxDelay;
        }

        public void setMaxDelay(@Nullable Duration maxDelay) {
            this.maxDelay = maxDelay;
        }

        public @Nullable Double getMultiplier() {
            return multiplier;
        }

        public void setMultiplier(@Nullable Double multiplier) {
            this.multiplier = multiplier;
        }

        public @Nullable Double getJitter() {
            return jitter;
        }

        public void setJitter(@Nullable Double jitter) {
            this.jitter = jitter;
        }

        public @Nullable Integer getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(@Nullable Integer maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public @Nullable Duration getBudget() {
            return budget;
        }

        public void setBudget(@Nullable Duration budget) {
            this.budget = budget;
        }

        public @Nullable Boolean getForever() {
            return forever;
        }

        public void setForever(@Nullable Boolean forever) {
            this.forever = forever;
        }

        RetryPolicy applyTo(RetryPolicy base) {
            RetryPolicy current = base;
            if (initialDelay != null || maxDelay != null) {
                current = current.withBackoff(
                    initialDelay != null ? initialDelay : current.initialDelay(),
                    maxDelay != null ? maxDelay : current.maxDelay()
                );
            }
            if (multiplier != null) {
                current = current.withMultiplier(multiplier);
            }
            if (jitter != null) {
                current = current.withJitter(jitter);
            }
            if (Boolean.TRUE.equals(forever)) {
                current = current.forever();
            } else if (budget != null) {
                current = current.giveUpAfter(budget);
            } else if (maxAttempts != null) {
                current = current.attempts(maxAttempts);
            }
            return current;
        }
    }

    /** Metrics configuration under {@code varde.metrics.*}. */
    public static final class Metrics {
        private boolean queueGaugesEnabled = true;
        private Duration queueRefreshInterval = Duration.ofSeconds(10);

        public boolean isQueueGaugesEnabled() {
            return queueGaugesEnabled;
        }

        public void setQueueGaugesEnabled(boolean queueGaugesEnabled) {
            this.queueGaugesEnabled = queueGaugesEnabled;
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
    }

    public static final class Ui {
        private boolean enabled = false;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable String bearerToken;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("varde.ui.port must be in [0, 65535]");
            }
            this.port = port;
        }

        public @Nullable String getBearerToken() {
            return bearerToken;
        }

        public void setBearerToken(@Nullable String bearerToken) {
            this.bearerToken = bearerToken;
        }
    }

    public static final class Recurring {
        private boolean enabled = true;
        private @Nullable Boolean migrateSchema;
        private boolean pruneUnregistered = false;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public @Nullable Boolean getMigrateSchema() {
            return migrateSchema;
        }

        public void setMigrateSchema(@Nullable Boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
        }

        public boolean resolveMigrateSchema(boolean globalDefault) {
            return migrateSchema != null ? migrateSchema : globalDefault;
        }

        public boolean isPruneUnregistered() {
            return pruneUnregistered;
        }

        public void setPruneUnregistered(boolean pruneUnregistered) {
            this.pruneUnregistered = pruneUnregistered;
        }
    }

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

    public @Nullable String getNodeName() {
        return nodeName;
    }

    public void setNodeName(@Nullable String nodeName) {
        this.nodeName = nodeName;
    }

    public boolean isMigrateSchema() {
        return migrateSchema;
    }

    /** Postgres schema for Varde's tables ({@code varde.schema}, default {@code varde}). */
    public String getSchema() {
        return schema;
    }

    public void setSchema(String schema) {
        this.schema = schema;
    }

    public void setMigrateSchema(boolean migrateSchema) {
        this.migrateSchema = migrateSchema;
    }

    public boolean isManagePartitions() {
        return managePartitions;
    }

    public void setManagePartitions(boolean managePartitions) {
        this.managePartitions = managePartitions;
    }

    public Duration getReindexInterval() {
        return reindexInterval;
    }

    public void setReindexInterval(Duration reindexInterval) {
        this.reindexInterval = reindexInterval;
    }

    public double getReindexBloatThreshold() {
        return reindexBloatThreshold;
    }

    public void setReindexBloatThreshold(double reindexBloatThreshold) {
        this.reindexBloatThreshold = reindexBloatThreshold;
    }

    public boolean isListenNotifications() {
        return listenNotifications;
    }

    public void setListenNotifications(boolean listenNotifications) {
        this.listenNotifications = listenNotifications;
    }

    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public void setHeartbeatInterval(Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    public Duration getNodeLease() {
        return nodeLease;
    }

    public void setNodeLease(Duration nodeLease) {
        this.nodeLease = nodeLease;
    }

    public Duration getNodeRetention() {
        return nodeRetention;
    }

    public void setNodeRetention(Duration nodeRetention) {
        this.nodeRetention = nodeRetention;
    }

    public Duration getShutdownDrainTimeout() {
        return shutdownDrainTimeout;
    }

    public void setShutdownDrainTimeout(Duration shutdownDrainTimeout) {
        this.shutdownDrainTimeout = shutdownDrainTimeout;
    }

    public int getMaxDbInFlight() {
        return maxDbInFlight;
    }

    public void setMaxDbInFlight(int maxDbInFlight) {
        if (maxDbInFlight < 1) {
            throw new IllegalArgumentException("varde.max-db-in-flight must be >= 1");
        }
        this.maxDbInFlight = maxDbInFlight;
    }

    public int getMaxPayloadBytes() {
        return maxPayloadBytes;
    }

    public void setMaxPayloadBytes(int maxPayloadBytes) {
        if (maxPayloadBytes < 0) {
            throw new IllegalArgumentException("varde.max-payload-bytes must be >= 0");
        }
        this.maxPayloadBytes = maxPayloadBytes;
    }
}
