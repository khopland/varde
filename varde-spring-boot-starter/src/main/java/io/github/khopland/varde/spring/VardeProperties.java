package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHealthPolicy;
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
    private @Nullable String dataSource;
    private boolean startNewTopicsPaused = false;
    private boolean migrateSchema = true;
    private String schema = "varde";
    /** Whether Varde-owned push/claim/commit transactions wait for Postgres WAL fsync (set false for async commit). */
    private boolean synchronousCommit = true;
    /** How often to rebuild bloated run_queue indexes concurrently (0 disables). */
    private Duration reindexInterval = Duration.ofDays(1);
    /** Estimated dead-space fraction (0..1) at which an index of at least 64 MiB is rebuilt. */
    private double reindexBloatThreshold = 0.7;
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
    private final Health health = new Health();
    private final TopicOverride defaults = new TopicOverride();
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

    public Health getHealth() {
        return health;
    }

    public TopicOverride getDefaults() {
        return defaults;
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
        private Duration runPruneInterval = Duration.ofHours(1);
        private final WorkflowOverride defaults = new WorkflowOverride();
        private final Map<String, WorkflowOverride> workflows = new LinkedHashMap<>();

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

        public Duration getRunPruneInterval() {
            return runPruneInterval;
        }

        public void setRunPruneInterval(Duration runPruneInterval) {
            this.runPruneInterval = runPruneInterval;
        }

        public WorkflowOverride getDefaults() {
            return defaults;
        }

        public Map<String, WorkflowOverride> getWorkflows() {
            return workflows;
        }
    }

    /** Per-workflow option overrides under {@code varde.flow.defaults.*} and {@code varde.flow.workflows.<name>.*}. */
    public static final class WorkflowOverride {
        private @Nullable Integer concurrency;
        private @Nullable Duration activationDeadline;
        private @Nullable Duration retention;
        private @Nullable Integer version;
        private @Nullable String keyUniqueness;
        private @Nullable Duration keyUniquenessDuration;
        private final RetryOverride retry = new RetryOverride();

        public @Nullable Integer getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(@Nullable Integer concurrency) {
            this.concurrency = concurrency;
        }

        public @Nullable Duration getActivationDeadline() {
            return activationDeadline;
        }

        public void setActivationDeadline(@Nullable Duration activationDeadline) {
            this.activationDeadline = activationDeadline;
        }

        public @Nullable Duration getRetention() {
            return retention;
        }

        public void setRetention(@Nullable Duration retention) {
            this.retention = retention;
        }

        public @Nullable Integer getVersion() {
            return version;
        }

        public void setVersion(@Nullable Integer version) {
            this.version = version;
        }

        public @Nullable String getKeyUniqueness() {
            return keyUniqueness;
        }

        public void setKeyUniqueness(@Nullable String keyUniqueness) {
            this.keyUniqueness = keyUniqueness;
        }

        public @Nullable Duration getKeyUniquenessDuration() {
            return keyUniquenessDuration;
        }

        public void setKeyUniquenessDuration(@Nullable Duration keyUniquenessDuration) {
            this.keyUniquenessDuration = keyUniquenessDuration;
        }

        public RetryOverride getRetry() {
            return retry;
        }
    }

    /** Configuration properties for {@code varde-feed} under {@code varde.feed.*}. */
    public static final class Feed {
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
    }

    /** Per-feed option overrides under {@code varde.feed.defaults.*} and {@code varde.feed.feeds.<name>.*}. */
    public static final class FeedOverride {
        private @Nullable Integer pageSize;
        private @Nullable Duration pollInterval;
        private @Nullable Integer concurrency;
        private @Nullable String poisonPolicy;
        private @Nullable Boolean startPaused;
        /** How long the deduplication keys of a feed are remembered after they were last seen. */
        private @Nullable Duration dedupRetention;
        /** Deduplication scope: {@code PERSISTENT} (default) or {@code RUN}. */
        private @Nullable String dedupScope;
        /** How failing partitions affect Actuator health: {@code DOWN} (default), {@code DEGRADED}, or {@code IGNORE}. */
        private @Nullable String healthOnError;
        /** How long a partition may fail before affecting Actuator health. */
        private @Nullable Duration healthGracePeriod;
        /** Auto-pause a partition after this many consecutive poll failures ({@code 0} disables auto-pause). */
        private @Nullable Integer maxConsecutiveFailures;
        private final RetryOverride retry = new RetryOverride();
        /** How a paused feed or partition affects Actuator health reporting ({@code IGNORE}, {@code DEGRADED}, {@code DOWN}). */
        private @Nullable String healthOnPause;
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

        public @Nullable String getPoisonPolicy() {
            return poisonPolicy;
        }

        public void setPoisonPolicy(@Nullable String poisonPolicy) {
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

        public @Nullable String getDedupScope() {
            return dedupScope;
        }

        public void setDedupScope(@Nullable String dedupScope) {
            this.dedupScope = dedupScope;
        }

        public @Nullable String getHealthOnError() {
            return healthOnError;
        }

        public void setHealthOnError(@Nullable String healthOnError) {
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

        public RetryOverride getRetry() {
            return retry;
        }

        public @Nullable String getHealthOnPause() {
            return healthOnPause;
        }

        public void setHealthOnPause(@Nullable String healthOnPause) {
            this.healthOnPause = healthOnPause;
        }

        public @Nullable Duration getPauseGracePeriod() {
            return pauseGracePeriod;
        }

        public void setPauseGracePeriod(@Nullable Duration pauseGracePeriod) {
            this.pauseGracePeriod = pauseGracePeriod;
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
        private @Nullable Boolean synchronousCommit;
        private @Nullable Integer concurrency;
        private @Nullable Integer batchSize;
        private @Nullable Duration pollInterval;
        private @Nullable Duration listeningPollInterval;
        private @Nullable Duration batchDeadline;
        private @Nullable Integer settingsVersion;
        private @Nullable Boolean startPaused;
        private @Nullable Boolean replaceable;
        private @Nullable LaneBlocking laneBlocking;
        private final RetryOverride retry = new RetryOverride();
        private final RetentionOverride retention = new RetentionOverride();
        private final DeadLetterAutoReviveOverride deadLetterAutoRevive = new DeadLetterAutoReviveOverride();
        private final HealthOverride health = new HealthOverride();

        public @Nullable Ordering getOrdering() {
            return ordering;
        }

        public void setOrdering(@Nullable Ordering ordering) {
            this.ordering = ordering;
        }

        public @Nullable Boolean getSynchronousCommit() {
            return synchronousCommit;
        }

        public void setSynchronousCommit(@Nullable Boolean synchronousCommit) {
            this.synchronousCommit = synchronousCommit;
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

        public @Nullable Boolean getStartPaused() {
            return startPaused;
        }

        public void setStartPaused(@Nullable Boolean startPaused) {
            this.startPaused = startPaused;
        }

        public @Nullable Boolean getReplaceable() {
            return replaceable;
        }

        public void setReplaceable(@Nullable Boolean replaceable) {
            this.replaceable = replaceable;
        }

        public @Nullable LaneBlocking getLaneBlocking() {
            return laneBlocking;
        }

        public void setLaneBlocking(@Nullable LaneBlocking laneBlocking) {
            this.laneBlocking = laneBlocking;
        }

        public RetryOverride getRetry() {
            return retry;
        }

        public RetentionOverride getRetention() {
            return retention;
        }

        public DeadLetterAutoReviveOverride getDeadLetterAutoRevive() {
            return deadLetterAutoRevive;
        }

        public HealthOverride getHealth() {
            return health;
        }

        TopicOptions applyTo(TopicOptions base) {
            TopicOptions.Builder b = base.toBuilder()
                .retryPolicy(retry.applyTo(base.retryPolicy()))
                .retention(retention.applyTo(base.retention()))
                .deadLetterAutoRevive(deadLetterAutoRevive.applyTo(base.deadLetterAutoRevive()))
                .healthPolicy(health.applyTo(base.healthPolicy()));
            applyFields(b);
            return b.build();
        }

        void applyToBuilder(TopicOptions.Builder b) {
            if (retry.hasAnyOverride()) {
                b.retryPolicy(retry.applyTo(TopicOptions.defaults().retryPolicy()));
            }
            if (retention.hasAnyOverride()) {
                b.retention(retention.applyTo(Retention.defaults()));
            }
            if (deadLetterAutoRevive.hasAnyOverride()) {
                b.deadLetterAutoRevive(deadLetterAutoRevive.applyTo(null));
            }
            if (health.hasAnyOverride()) {
                b.healthPolicy(health.applyTo(null));
            }
            applyFields(b);
        }

        private void applyFields(TopicOptions.Builder b) {
            if (ordering != null) {
                b.ordering(ordering);
            }
            if (synchronousCommit != null) {
                b.synchronousCommit(synchronousCommit);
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
            if (startPaused != null) {
                b.startPaused(startPaused);
            }
            if (replaceable != null) {
                b.replaceable(replaceable);
            }
            if (laneBlocking != null) {
                b.laneBlocking(laneBlocking);
            }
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

        boolean hasAnyOverride() {
            return succeeded != null || filtered != null || cancelled != null
                || expired != null || discarded != null || deadLetters != null;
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

    /**
     * Per-topic dead-letter auto-revive overrides under {@code varde.defaults.dead-letter-auto-revive.*} and
     * {@code varde.topics.<name>.dead-letter-auto-revive.*}.
     */
    public static final class DeadLetterAutoReviveOverride {
        private @Nullable Boolean enabled;
        private @Nullable Duration after;
        private @Nullable Integer maxRevives;
        private @Nullable Boolean forever;

        public @Nullable Boolean getEnabled() {
            return enabled;
        }

        public void setEnabled(@Nullable Boolean enabled) {
            this.enabled = enabled;
        }

        public @Nullable Duration getAfter() {
            return after;
        }

        public void setAfter(@Nullable Duration after) {
            this.after = after;
        }

        public @Nullable Integer getMaxRevives() {
            return maxRevives;
        }

        public void setMaxRevives(@Nullable Integer maxRevives) {
            this.maxRevives = maxRevives;
        }

        public @Nullable Boolean getForever() {
            return forever;
        }

        public void setForever(@Nullable Boolean forever) {
            this.forever = forever;
        }

        boolean hasAnyOverride() {
            return enabled != null || after != null || maxRevives != null || forever != null;
        }

        @Nullable DeadLetterAutoRevive applyTo(@Nullable DeadLetterAutoRevive base) {
            if (!hasAnyOverride()) {
                return base;
            }
            if (Boolean.FALSE.equals(enabled)) {
                return null;
            }
            if (Boolean.TRUE.equals(forever) && maxRevives != null) {
                throw new IllegalArgumentException(
                    "dead-letter-auto-revive cannot set both forever=true and max-revives");
            }
            Duration effectiveAfter = after != null ? after : (base != null ? base.after() : null);
            if (effectiveAfter == null) {
                throw new IllegalArgumentException(
                    "dead-letter-auto-revive.after must be set when enabling dead-letter auto-revive");
            }
            Integer effectiveMax;
            if (Boolean.TRUE.equals(forever)) {
                effectiveMax = null;
            } else if (maxRevives != null) {
                effectiveMax = maxRevives;
            } else if (base != null) {
                effectiveMax = base.maxRevives();
            } else {
                effectiveMax = null;
            }
            return new DeadLetterAutoRevive(effectiveAfter, effectiveMax);
        }
    }

    /** Global health thresholds under {@code varde.health.*}. Local to this node. */
    public static final class Health {
        private @Nullable Long maxTotalQueueSize;

        public @Nullable Long getMaxTotalQueueSize() {
            return maxTotalQueueSize;
        }

        public void setMaxTotalQueueSize(@Nullable Long maxTotalQueueSize) {
            this.maxTotalQueueSize = maxTotalQueueSize;
        }
    }

    /**
     * Per-topic SLA health overrides under {@code varde.defaults.health.*} and
     * {@code varde.topics.<name>.health.*}. Local to this node and not stored in {@code varde.topic}.
     */
    public static final class HealthOverride {
        private @Nullable Boolean enabled;
        private @Nullable Double maxFailureRate;
        private @Nullable Duration maxIdleTime;
        private @Nullable Duration failureWindow;
        private @Nullable Long minSamples;
        private @Nullable Long maxQueueSize;

        public @Nullable Boolean getEnabled() {
            return enabled;
        }

        public void setEnabled(@Nullable Boolean enabled) {
            this.enabled = enabled;
        }

        public @Nullable Double getMaxFailureRate() {
            return maxFailureRate;
        }

        public void setMaxFailureRate(@Nullable Double maxFailureRate) {
            this.maxFailureRate = maxFailureRate;
        }

        public @Nullable Duration getMaxIdleTime() {
            return maxIdleTime;
        }

        public void setMaxIdleTime(@Nullable Duration maxIdleTime) {
            this.maxIdleTime = maxIdleTime;
        }

        public @Nullable Duration getFailureWindow() {
            return failureWindow;
        }

        public void setFailureWindow(@Nullable Duration failureWindow) {
            this.failureWindow = failureWindow;
        }

        public @Nullable Long getMinSamples() {
            return minSamples;
        }

        public void setMinSamples(@Nullable Long minSamples) {
            this.minSamples = minSamples;
        }

        public @Nullable Long getMaxQueueSize() {
            return maxQueueSize;
        }

        public void setMaxQueueSize(@Nullable Long maxQueueSize) {
            this.maxQueueSize = maxQueueSize;
        }

        boolean hasAnyOverride() {
            return enabled != null || maxFailureRate != null || maxIdleTime != null
                || failureWindow != null || minSamples != null || maxQueueSize != null;
        }

        @Nullable TopicHealthPolicy applyTo(@Nullable TopicHealthPolicy base) {
            if (!hasAnyOverride()) {
                return base;
            }
            if (Boolean.FALSE.equals(enabled)) {
                return null;
            }
            Double effectiveFailureRate = maxFailureRate != null
                ? maxFailureRate
                : (base != null ? base.maxFailureRate() : null);
            Duration effectiveIdleTime = maxIdleTime != null
                ? maxIdleTime
                : (base != null ? base.maxIdleTime() : null);
            Duration effectiveWindow = failureWindow != null
                ? failureWindow
                : (base != null ? base.failureWindow() : TopicHealthPolicy.DEFAULT_FAILURE_WINDOW);
            long effectiveMinSamples = minSamples != null
                ? minSamples
                : (base != null ? base.minSamples() : TopicHealthPolicy.DEFAULT_MIN_SAMPLES);
            Long effectiveMaxQueueSize = maxQueueSize != null
                ? maxQueueSize
                : (base != null ? base.maxQueueSize() : null);
            return new TopicHealthPolicy(
                effectiveFailureRate,
                effectiveIdleTime,
                effectiveWindow,
                effectiveMinSamples,
                effectiveMaxQueueSize
            );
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

        boolean hasAnyOverride() {
            return initialDelay != null || maxDelay != null || multiplier != null || jitter != null
                || maxAttempts != null || budget != null || forever != null;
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

        public Duration getQueueRefreshInterval() {
            return queueRefreshInterval;
        }

        public void setQueueRefreshInterval(Duration queueRefreshInterval) {
            if (queueRefreshInterval.isZero() || queueRefreshInterval.isNegative()) {
                throw new IllegalArgumentException("varde.metrics.queue-refresh-interval must be > 0");
            }
            this.queueRefreshInterval = queueRefreshInterval;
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

    public static final class Ui {
        private boolean enabled = false;
        private String host = "127.0.0.1";
        private int port = 8085;
        private @Nullable String bearerToken;
        /**
         * Further hosts the dashboard is opened at, such as varde.example.com or 10.0.0.5:8085. Needed
         * behind a proxy, and to listen on every interface (0.0.0.0 or ::).
         */
        private List<String> allowedHosts = new ArrayList<>();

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

        public List<String> getAllowedHosts() {
            return allowedHosts;
        }

        public void setAllowedHosts(List<String> allowedHosts) {
            this.allowedHosts = allowedHosts != null ? new ArrayList<>(allowedHosts) : new ArrayList<>();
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

    /** Optional bean name of the {@link javax.sql.DataSource} for Varde ({@code varde.data-source}). */
    public @Nullable String getDataSource() {
        return dataSource;
    }

    public void setDataSource(@Nullable String dataSource) {
        this.dataSource = dataSource;
    }

    /** Whether newly created topics start paused ({@code varde.start-new-topics-paused}). */
    public boolean isStartNewTopicsPaused() {
        return startNewTopicsPaused;
    }

    public void setStartNewTopicsPaused(boolean startNewTopicsPaused) {
        this.startNewTopicsPaused = startNewTopicsPaused;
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

    public boolean isSynchronousCommit() {
        return synchronousCommit;
    }

    public void setSynchronousCommit(boolean synchronousCommit) {
        this.synchronousCommit = synchronousCommit;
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
