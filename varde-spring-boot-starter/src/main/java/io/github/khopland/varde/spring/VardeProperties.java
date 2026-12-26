package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.DeadLetterAutoRevive;
import io.github.khopland.varde.HeaderKey;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetryPolicy;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.TopicOptions;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.DeprecatedConfigurationProperty;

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
    private boolean listenNotifications = true;
    /**
     * JDBC URL for the connection that listens for notifications, if the data source goes through PgBouncer or another
     * pooler in transaction mode.
     */
    private @Nullable String listenUrl;
    private Duration heartbeatInterval = Duration.ofSeconds(5);
    private Duration nodeLease = Duration.ofSeconds(30);
    /**
     * Whether to use timings that let a handler wait at a breakpoint. By default they are used if a debugger started this JVM
     * or it waited for one, and with Spring Boot DevTools also if one can connect.
     */
    private @Nullable Boolean debugging;
    private Duration nodeRetention = Duration.ofDays(7);
    /** How long finished (completed or cancelled) batches are kept. */
    private Duration batchRetention = Duration.ofDays(30);
    private Duration adminHistoryRetention = Duration.ofDays(30);
    private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
    /** Most database operations at once; by default 16, or the size of the connection pool if that is smaller. */
    private @Nullable Integer maxDbInFlight;
    private int maxPayloadBytes = 0;
    private boolean dedicatedHeartbeatPool = true;
    private List<String> mdcHeaders = new ArrayList<>();
    private final Headers headers = new Headers();
    /** Whether this node runs tasks (worker) or only pushes them (producer-only). */
    private Mode mode = Mode.WORKER;
    private final Worker worker = new Worker();
    private final Processing processing = new Processing();
    private final Health health = new Health();
    private final DevTools devtools = new DevTools();
    private final KeptLogs failureLogs = new KeptLogs();
    private final TopicOverride defaults = new TopicOverride();
    private final Map<String, TopicOverride> topics = new LinkedHashMap<>();

    public @Nullable Boolean getDebugging() {
        return debugging;
    }

    public void setDebugging(@Nullable Boolean debugging) {
        this.debugging = debugging;
    }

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

    public Headers getHeaders() {
        return headers;
    }

    public Mode getMode() {
        return mode;
    }

    public void setMode(Mode mode) {
        this.mode = mode;
    }

    public Worker getWorker() {
        return worker;
    }

    public Processing getProcessing() {
        return processing;
    }

    /** Whether this node only pushes tasks, by {@code varde.mode} or the older {@code varde.processing.enabled}. */
    boolean producerOnly() {
        return mode == Mode.PRODUCER_ONLY || !processing.isEnabled();
    }

    /** {@code varde.worker.include-topics} and the older {@code varde.processing.include}. */
    List<String> includeTopics() {
        List<String> all = new ArrayList<>(worker.getIncludeTopics());
        all.addAll(processing.getInclude());
        return all;
    }

    /** {@code varde.worker.exclude-topics} and the older {@code varde.processing.exclude}. */
    List<String> excludeTopics() {
        List<String> all = new ArrayList<>(worker.getExcludeTopics());
        all.addAll(processing.getExclude());
        return all;
    }

    /** Task headers that follow a chain of work. */
    public static class Headers {
        /** Names of the headers that tasks and workflow runs hand on to the work they start. */
        private List<String> propagate = new ArrayList<>();
        /** Where those headers are in the MDC, by the name of the header. */
        private Map<String, String> mdc = new LinkedHashMap<>();
        /** Names of the headers to have in the OpenTelemetry baggage, which is sent to the services that a handler calls. */
        private List<String> baggage = new ArrayList<>();

        public List<String> getPropagate() {
            return propagate;
        }

        public void setPropagate(List<String> propagate) {
            this.propagate = propagate != null ? new ArrayList<>(propagate) : new ArrayList<>();
        }

        public Map<String, String> getMdc() {
            return mdc;
        }

        public void setMdc(Map<String, String> mdc) {
            this.mdc = mdc != null ? new LinkedHashMap<>(mdc) : new LinkedHashMap<>();
        }

        public List<String> getBaggage() {
            return baggage;
        }

        public void setBaggage(List<String> baggage) {
            this.baggage = baggage != null ? new ArrayList<>(baggage) : new ArrayList<>();
        }

        List<HeaderKey<String>> propagatedKeys() {
            for (String name : mdc.keySet()) {
                if (!propagate.contains(name)) {
                    throw new IllegalArgumentException(
                        "varde.headers.mdc has '" + name + "', which is not one of varde.headers.propagate");
                }
            }
            return propagate.stream().map(name -> {
                String mdcKey = mdc.get(name);
                return mdcKey != null ? key(name).withMdcKey(mdcKey) : key(name);
            }).toList();
        }

        List<HeaderKey<String>> baggageKeys() {
            return baggage.stream().map(Headers::key).toList();
        }

        private static HeaderKey<String> key(String name) {
            return Stream.of(HeaderKey.CORRELATION_ID, HeaderKey.TENANT_ID, HeaderKey.ACTOR_ID)
                .filter(known -> known.name().equals(name)).findFirst().orElseGet(() -> HeaderKey.ofString(name));
        }
    }

    /** What a node does with tasks. */
    public enum Mode {
        /** Runs the tasks of the topics it has handlers for, as {@code varde.worker.*} allows. */
        WORKER,
        /** Only pushes tasks, as {@code Varde.Builder.producerOnly()}: no workers, {@code LISTEN}, node row or housekeeping. */
        PRODUCER_ONLY
    }

    /** Which of its topics a worker node runs, so that deployments of the same code can run different topics. */
    public static final class Worker {
        /** Topics this node runs, by name or with * for any characters; all if empty. */
        private List<String> includeTopics = new ArrayList<>();
        /** Topics this node doesn't run, by name or with * for any characters; wins over include-topics. */
        private List<String> excludeTopics = new ArrayList<>();

        public List<String> getIncludeTopics() {
            return includeTopics;
        }

        public void setIncludeTopics(List<String> includeTopics) {
            this.includeTopics = includeTopics != null ? new ArrayList<>(includeTopics) : new ArrayList<>();
        }

        public List<String> getExcludeTopics() {
            return excludeTopics;
        }

        public void setExcludeTopics(List<String> excludeTopics) {
            this.excludeTopics = excludeTopics != null ? new ArrayList<>(excludeTopics) : new ArrayList<>();
        }
    }

    public Health getHealth() {
        return health;
    }

    public DevTools getDevtools() {
        return devtools;
    }

    public KeptLogs getFailureLogs() {
        return failureLogs;
    }

    /** The last log lines of a failed attempt, which are kept with it in the database. */
    public static final class KeptLogs {
        /**
         * Whether to keep them. By default only with Spring Boot DevTools, since log lines may hold personal data.
         */
        private @Nullable Boolean enabled;
        /** How many lines to keep, from 1 to 500. */
        private int maxLines = 50;
        /** About how many bytes they may take together, from 1000 to 65536. */
        private int maxBytes = 8_000;
        /** Regular expressions for what to mask in the messages, besides passwords and tokens, which are masked anyway. */
        private List<String> mask = new ArrayList<>();

        boolean isWanted(boolean developing) {
            return enabled != null ? enabled : developing;
        }

        FailureLogs settings() {
            FailureLogs settings = FailureLogs.defaults().withMaxLines(maxLines).withMaxBytes(maxBytes);
            for (String pattern : mask) {
                settings = settings.withMask(Pattern.compile(pattern));
            }
            return settings;
        }

        public @Nullable Boolean getEnabled() {
            return enabled;
        }

        public void setEnabled(@Nullable Boolean enabled) {
            this.enabled = enabled;
        }

        public int getMaxLines() {
            return maxLines;
        }

        public void setMaxLines(int maxLines) {
            this.maxLines = maxLines;
        }

        public int getMaxBytes() {
            return maxBytes;
        }

        public void setMaxBytes(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        public List<String> getMask() {
            return mask;
        }

        public void setMask(@Nullable List<String> mask) {
            this.mask = mask != null ? new ArrayList<>(mask) : new ArrayList<>();
        }
    }

    /** Local development defaults applied when Spring Boot DevTools is on the classpath. */
    public static final class DevTools {
        /**
         * Whether to use shorter local lifecycle timings ({@code shutdown-drain-timeout=2s},
         * {@code heartbeat-interval=2s}, {@code node-lease=6s}) when Spring Boot DevTools is on the
         * classpath and those properties are not explicitly configured.
         */
        private boolean fastLifecycle = true;

        public boolean isFastLifecycle() {
            return fastLifecycle;
        }

        public void setFastLifecycle(boolean fastLifecycle) {
            this.fastLifecycle = fastLifecycle;
        }
    }

    public TopicOverride getDefaults() {
        return defaults;
    }

    public Map<String, TopicOverride> getTopics() {
        return topics;
    }

    /** The older names of {@code varde.mode} and {@code varde.worker.*}, which still work. */
    public static final class Processing {
        private boolean enabled = true;
        private List<String> include = new ArrayList<>();
        private List<String> exclude = new ArrayList<>();

        @DeprecatedConfigurationProperty(replacement = "varde.mode", reason = "varde.mode=producer-only says what it does", since = "0.3.0")
        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        @DeprecatedConfigurationProperty(replacement = "varde.worker.include-topics", since = "0.3.0")
        public List<String> getInclude() {
            return include;
        }

        public void setInclude(List<String> include) {
            this.include = include != null ? new ArrayList<>(include) : new ArrayList<>();
        }

        @DeprecatedConfigurationProperty(replacement = "varde.worker.exclude-topics", since = "0.3.0")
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
        private @Nullable Duration executionTimeout;
        private @Nullable Integer settingsVersion;
        private @Nullable Boolean startPaused;
        private @Nullable Boolean replaceable;
        private @Nullable LaneBlocking laneBlocking;
        private @Nullable Integer maxConcurrencyPerKey;
        private @Nullable Integer clusterConcurrency;
        private @Nullable List<String> aliases;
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

        /** A hard limit on one handler execution, which handlers cannot extend; see {@code TopicOptions.executionTimeout}. */
        public @Nullable Duration getExecutionTimeout() {
            return executionTimeout;
        }

        public void setExecutionTimeout(@Nullable Duration executionTimeout) {
            this.executionTimeout = executionTimeout;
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

        /** For {@code FAIR} topics: the most tasks of one fairness key running at once across the cluster. */
        public @Nullable Integer getMaxConcurrencyPerKey() {
            return maxConcurrencyPerKey;
        }

        public void setMaxConcurrencyPerKey(@Nullable Integer maxConcurrencyPerKey) {
            this.maxConcurrencyPerKey = maxConcurrencyPerKey;
        }

        /** About how many tasks of the topic run at once on all nodes together, which share it out evenly. */
        public @Nullable Integer getClusterConcurrency() {
            return clusterConcurrency;
        }

        public void setClusterConcurrency(@Nullable Integer clusterConcurrency) {
            this.clusterConcurrency = clusterConcurrency;
        }

        public @Nullable List<String> getAliases() {
            return aliases;
        }

        /** Names that the topic had before; what is in it stays when it is renamed. */
        public void setAliases(@Nullable List<String> aliases) {
            this.aliases = aliases;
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
            if (executionTimeout != null) {
                b.executionTimeout(executionTimeout);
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
            if (maxConcurrencyPerKey != null) {
                b.maxConcurrencyPerKey(maxConcurrencyPerKey);
            }
            if (clusterConcurrency != null) {
                b.clusterConcurrency(clusterConcurrency);
            }
            if (aliases != null) {
                b.aliases(aliases);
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

    public boolean isListenNotifications() {
        return listenNotifications;
    }

    public void setListenNotifications(boolean listenNotifications) {
        this.listenNotifications = listenNotifications;
    }

    public @Nullable String getListenUrl() {
        return listenUrl;
    }

    public void setListenUrl(@Nullable String listenUrl) {
        this.listenUrl = listenUrl;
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

    public Duration getBatchRetention() {
        return batchRetention;
    }

    public void setBatchRetention(Duration batchRetention) {
        this.batchRetention = batchRetention;
    }

    public Duration getAdminHistoryRetention() {
        return adminHistoryRetention;
    }

    public void setAdminHistoryRetention(Duration adminHistoryRetention) {
        this.adminHistoryRetention = adminHistoryRetention;
    }

    public Duration getShutdownDrainTimeout() {
        return shutdownDrainTimeout;
    }

    public void setShutdownDrainTimeout(Duration shutdownDrainTimeout) {
        this.shutdownDrainTimeout = shutdownDrainTimeout;
    }

    public @Nullable Integer getMaxDbInFlight() {
        return maxDbInFlight;
    }

    public void setMaxDbInFlight(@Nullable Integer maxDbInFlight) {
        if (maxDbInFlight != null && maxDbInFlight < 1) {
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
