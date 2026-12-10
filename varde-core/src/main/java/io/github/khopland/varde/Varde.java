package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.VardeEngine;

import org.jspecify.annotations.Nullable;

/**
 * Entry point for pushing tasks, running virtual-thread workers, and administering topics.
 */
public interface Varde extends AutoCloseable {

    /** Starts schema migration (if enabled), node registration, heartbeats, housekeeper, and workers. */
    void start();

    /** True if the engine is running and its node lease is currently valid (not fenced). */
    boolean isRunning();

    /** True if the engine is running, not fenced, and the last heartbeat succeeded. */
    boolean isHealthy();

    /** Detailed health snapshot including upcoming partition readiness and topic config drift. */
    VardeHealth health();

    /** Enqueues a single task, joining the active {@link TransactionBinding} if one exists. */
    <T> PushResult push(TaskDraft<T> draft);

    /** Enqueues a batch of tasks on the same topic in a single round trip. */
    <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

    /**
     * Returns a pusher bound explicitly to the given JDBC connection (caller commits).
     *
     * <p>If the connection is in auto-commit mode, workers are woken right after each push. Otherwise
     * call {@link Pusher#afterCommit()} once you have committed; until then the tasks are only picked
     * up on the workers' next poll.
     */
    Pusher on(Connection connection);

    /** Administrative and inspection operations. */
    VardeAdmin admin();

    /** Gracefully stops claiming, drains in-flight tasks, unregisters the node, and closes resources. */
    @Override
    void close();

    /** Explicit-connection pusher; never commits or rolls back the caller's connection. */
    interface Pusher {
        <T> PushResult push(TaskDraft<T> draft);

        <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

        /**
         * Wakes workers (on this node and, via {@code NOTIFY}, on other nodes) for everything pushed
         * through this pusher since the last call. Call it after committing the connection; calling it
         * before commit or after a rollback only causes a harmless empty poll. Not needed in
         * auto-commit mode.
         */
        void afterCommit();
    }

    static Builder builder(DataSource dataSource) {
        return new Builder(dataSource);
    }

    final class Builder {
        private final DataSource dataSource;
        private @Nullable DataSource heartbeatDataSource;
        private String nodeName = defaultNodeName();
        private boolean migrateSchema = true;
        private boolean managePartitions = true;
        private boolean listenNotifications = true;
        private Duration heartbeatInterval = Duration.ofSeconds(5);
        private Duration nodeLease = Duration.ofSeconds(30);
        private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
        private int maxDbInFlight = 16;
        private int maxPayloadBytes = 0;
        private TransactionBinding transactionBinding = TransactionBinding.NONE;
        private Supplier<Duration> clockOffsetSupplier = () -> Duration.ZERO;
        private final List<VardeObserver> observers = new ArrayList<>();
        private final List<PayloadCodecs> codecResolvers = new ArrayList<>();
        private final Map<String, TopicRegistration<?>> topics = new LinkedHashMap<>();

        private Builder(DataSource dataSource) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        /** Dedicated 1–2 connection pool for heartbeats, isolated from worker/producer pool saturation. */
        public Builder heartbeatDataSource(@Nullable DataSource heartbeatDataSource) {
            this.heartbeatDataSource = heartbeatDataSource;
            return this;
        }

        public Builder nodeName(String nodeName) {
            this.nodeName = Objects.requireNonNull(nodeName, "nodeName");
            return this;
        }

        /** Disable when Flyway, Liquibase, or DBAs apply schema migrations externally. */
        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        /** Disable for DML-only database roles where DBAs or {@code pg_partman} manage partitions. */
        public Builder managePartitions(boolean managePartitions) {
            this.managePartitions = managePartitions;
            return this;
        }

        public Builder listenNotifications(boolean listenNotifications) {
            this.listenNotifications = listenNotifications;
            return this;
        }

        public Builder heartbeatInterval(Duration heartbeatInterval) {
            Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
            if (heartbeatInterval.isZero() || heartbeatInterval.isNegative()) {
                throw new IllegalArgumentException("heartbeatInterval must be > 0");
            }
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        public Builder nodeLease(Duration nodeLease) {
            Objects.requireNonNull(nodeLease, "nodeLease");
            if (nodeLease.isZero() || nodeLease.isNegative()) {
                throw new IllegalArgumentException("nodeLease must be > 0");
            }
            this.nodeLease = nodeLease;
            return this;
        }

        public Builder shutdownDrainTimeout(Duration shutdownDrainTimeout) {
            this.shutdownDrainTimeout = Objects.requireNonNull(shutdownDrainTimeout, "shutdownDrainTimeout");
            return this;
        }

        public Builder maxDbInFlight(int maxDbInFlight) {
            if (maxDbInFlight < 1) {
                throw new IllegalArgumentException("maxDbInFlight must be >= 1");
            }
            this.maxDbInFlight = maxDbInFlight;
            return this;
        }

        /** Maximum encoded payload size in bytes allowed on any push; 0 (default) means unlimited. */
        public Builder maxPayloadBytes(int maxPayloadBytes) {
            if (maxPayloadBytes < 0) {
                throw new IllegalArgumentException("maxPayloadBytes must be >= 0");
            }
            this.maxPayloadBytes = maxPayloadBytes;
            return this;
        }

        public Builder transactionBinding(TransactionBinding transactionBinding) {
            this.transactionBinding = Objects.requireNonNull(transactionBinding, "transactionBinding");
            return this;
        }

        /** Test-only hook supplying a time offset applied via the {@code varde.clock_offset} GUC. */
        public Builder clockOffsetSupplier(Supplier<Duration> clockOffsetSupplier) {
            this.clockOffsetSupplier = Objects.requireNonNull(clockOffsetSupplier, "clockOffsetSupplier");
            return this;
        }

        public Builder codecs(PayloadCodecs codecs) {
            this.codecResolvers.add(Objects.requireNonNull(codecs, "codecs"));
            return this;
        }

        public Builder observer(VardeObserver observer) {
            this.observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        public <T> Builder topic(TopicRef<T> ref, TaskHandler<T> handler) {
            return topic(ref, TopicOptions.defaults(), handler);
        }

        public <T> Builder topic(TopicRef<T> ref, TopicOptions options, TaskHandler<T> handler) {
            Objects.requireNonNull(ref, "ref");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(handler, "handler");
            if (topics.containsKey(ref.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + ref.name());
            }
            topics.put(ref.name(), new TopicRegistration<>(ref, options, handler, null));
            return this;
        }

        public <T> Builder topicBatch(TopicRef<T> ref, TopicOptions options, BatchHandler<T> handler) {
            Objects.requireNonNull(ref, "ref");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(handler, "handler");
            if (topics.containsKey(ref.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + ref.name());
            }
            topics.put(ref.name(), new TopicRegistration<>(ref, options, null, handler));
            return this;
        }

        /**
         * Registers a non-owning producer-only topic (no local worker threads). Creates a topic stub if
         * missing without overwriting settings configured by consumer nodes, and skips config drift checks.
         */
        public <T> Builder producerTopic(TopicRef<T> ref) {
            Objects.requireNonNull(ref, "ref");
            if (topics.containsKey(ref.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + ref.name());
            }
            topics.put(ref.name(), new TopicRegistration<>(ref, null, null, null));
            return this;
        }

        /**
         * Registers an owning producer-only topic (no local worker threads) that declares and enforces
         * the topic's persisted {@link TopicOptions} on startup and in health drift checks.
         */
        public <T> Builder producerTopic(TopicRef<T> ref, TopicOptions options) {
            Objects.requireNonNull(ref, "ref");
            Objects.requireNonNull(options, "options");
            if (topics.containsKey(ref.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + ref.name());
            }
            topics.put(ref.name(), new TopicRegistration<>(ref, options, null, null));
            return this;
        }

        public Varde build() {
            if (nodeLease.compareTo(heartbeatInterval.multipliedBy(2)) < 0) {
                throw new IllegalArgumentException("nodeLease must be at least 2x heartbeatInterval");
            }
            List<PayloadCodecs> allCodecs = new ArrayList<>(codecResolvers);
            allCodecs.add(PayloadCodecs.builtIn());
            return new VardeEngine(
                dataSource,
                heartbeatDataSource != null ? heartbeatDataSource : dataSource,
                nodeName,
                migrateSchema,
                managePartitions,
                listenNotifications,
                heartbeatInterval,
                nodeLease,
                shutdownDrainTimeout,
                maxDbInFlight,
                maxPayloadBytes,
                transactionBinding,
                clockOffsetSupplier,
                VardeObserver.composite(observers),
                PayloadCodecs.chain(allCodecs),
                List.copyOf(topics.values())
            );
        }

        private static String defaultNodeName() {
            return "varde-" + ProcessHandle.current().pid();
        }
    }

    /** Internal registration descriptor passed to {@link VardeEngine}. */
    record TopicRegistration<T>(
        TopicRef<T> ref,
        @Nullable TopicOptions options,
        @Nullable TaskHandler<T> singleHandler,
        @Nullable BatchHandler<T> batchHandler
    ) {
        public boolean hasWorker() {
            return singleHandler != null || batchHandler != null;
        }

        /** True when this registration declares and owns the topic's persisted settings. */
        public boolean ownsSettings() {
            return options != null;
        }
    }
}
