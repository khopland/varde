package io.github.khopland.varde.spring;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import io.github.khopland.varde.HeaderKey;

import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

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
    private final Headers headers = new Headers();
    /** Whether this node runs tasks (worker) or only pushes them (producer-only). */
    private Mode mode = Mode.WORKER;
    private final Worker worker = new Worker();
    private final Health health = new Health();
    private final DevTools devtools = new DevTools();
    @NestedConfigurationProperty
    private final VardeTopicProperties defaults = new VardeTopicProperties();
    private final Map<String, VardeTopicProperties> topics = new LinkedHashMap<>();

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

    /** Whether this node only pushes tasks ({@code varde.mode=producer-only}). */
    boolean producerOnly() {
        return mode == Mode.PRODUCER_ONLY;
    }

    /** Task headers that follow a chain of work. */
    public static class Headers {
        /** Names of the headers that tasks hand on to the tasks they push. */
        private List<String> propagate = new ArrayList<>();
        /** Where those headers are in the MDC, by the name of the header. */
        private Map<String, String> mdc = new LinkedHashMap<>();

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

    public VardeTopicProperties getDefaults() {
        return defaults;
    }

    public Map<String, VardeTopicProperties> getTopics() {
        return topics;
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
