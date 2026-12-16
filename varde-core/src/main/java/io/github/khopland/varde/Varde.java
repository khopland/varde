package io.github.khopland.varde;

import java.sql.Connection;
import java.time.Duration;
import java.time.Year;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.steps.BatchContextRegistration;
import io.github.khopland.varde.steps.Pipeline;

import org.jspecify.annotations.Nullable;

/**
 * Entry point for pushing tasks, running virtual-thread workers, and administering topics.
 */
public interface Varde extends AutoCloseable {

    /** Starts schema migration (if enabled), node registration, heartbeats, housekeeper, and workers. */
    void start();

    /** True if the engine is running and its node lease is currently valid (not fenced). */
    boolean isRunning();

    /**
     * True while the engine has been started and not yet closed, even if the node lease is currently
     * fenced. Lifecycle containers (such as Spring's {@code SmartLifecycle}) should check this rather
     * than {@link #isRunning()} so {@link #close()} is always invoked on shutdown.
     */
    default boolean isLifecycleActive() {
        return isRunning();
    }

    /** True if the engine is running, not fenced, and the last heartbeat succeeded. */
    boolean isHealthy();

    /** Detailed health snapshot including upcoming partition readiness and topic config drift. */
    VardeHealth health();

    /** Enqueues a single task, joining the active {@link TransactionBinding} if one exists. */
    <T> PushResult push(TaskDraft<T> draft);

    /**
     * Enqueues a batch of tasks on the same topic in one transaction (the caller's, if one is bound).
     * Large batches are sent in chunks of up to 1,000 drafts per statement, all on the same
     * connection, so the batch still commits or rolls back as a whole. Every draft is encoded and
     * validated before the first chunk is sent. Results are in draft order.
     */
    <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

    /**
     * Pushes a fan-in batch: its children, and its callbacks held until every child has finished, in
     * one transaction (the caller's, if one is bound). See {@link BatchDraft} for the rules.
     */
    BatchResult pushBatch(BatchDraft batch);

    /**
     * Cancels every waiting, never-claimed task for {@code identifier} on {@code topic}, joining the
     * active {@link TransactionBinding} if one exists, so the cancel commits or rolls back with the
     * caller's own writes. Ready and scheduled tasks that no worker has claimed yet finish as
     * {@code CANCELLED}. Tasks that were ever claimed are untouched: running tasks keep running and
     * tasks waiting to retry still retry (use {@link VardeAdmin#cancel} for those).
     *
     * <p>Cancelling frees the task's {@code dedupKey} and its {@link Insertion#COALESCE} slot. The
     * lookup scans the topic's waiting tasks, so it is meant for occasional use, not as a hot path
     * on topics with a large backlog.
     *
     * @return the number of tasks cancelled (0 if the topic does not exist)
     */
    int cancelPending(TopicRef<?> topic, String identifier);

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

    /**
     * Returns a lightweight executable handle for a typed topic without requiring a handler up front.
     * Mount a handler separately with {@link Topic#handle(TaskHandler)}, {@link Topic#handleBatch(BatchHandler)},
     * or {@link Topic#handlePipeline(Consumer)}.
     */
    default <T> Topic<T> topic(String name, Class<T> payloadType) {
        return topic(TopicRef.of(name, payloadType));
    }

    /** Returns a lightweight executable handle for a typed topic using a {@link TypeRef}. */
    default <T> Topic<T> topic(String name, TypeRef<T> payloadType) {
        return topic(TopicRef.of(name, payloadType));
    }

    /** Returns a lightweight executable handle for an existing {@link TopicRef}. */
    default <T> Topic<T> topic(TopicRef<T> ref) {
        return new Topic<>(this, ref, TopicOptions.defaults());
    }

    /** Returns a lightweight executable handle for a typed topic with default {@link TopicOptions}. */
    default <T> Topic<T> topic(String name, Class<T> payloadType, TopicOptions options) {
        return topic(TopicRef.of(name, payloadType), options);
    }

    /** Returns a lightweight executable handle for a typed topic with default {@link TopicOptions}. */
    default <T> Topic<T> topic(String name, TypeRef<T> payloadType, TopicOptions options) {
        return topic(TopicRef.of(name, payloadType), options);
    }

    /** Returns a lightweight executable handle for an existing {@link TopicRef} with default {@link TopicOptions}. */
    default <T> Topic<T> topic(TopicRef<T> ref, TopicOptions options) {
        return new Topic<>(this, ref, options);
    }

    /** Returns a lightweight executable handle for a payload-less key-only topic. */
    default KeyTopic keyTopic(String name) {
        return new KeyTopic(this, TopicRef.of(name, Void.class), TopicOptions.defaults());
    }

    /** Returns a lightweight executable handle for a payload-less key-only topic with default {@link TopicOptions}. */
    default KeyTopic keyTopic(String name, TopicOptions options) {
        return new KeyTopic(this, TopicRef.of(name, Void.class), options);
    }

    /** Returns a handle for a dynamic family of typed topics keyed by {@code keyType}. */
    default <K, T> TopicFamily<K, T> topicFamily(String familyName, Class<K> keyType, Class<T> payloadType) {
        return topicFamily(familyName, keyType, TypeRef.of(payloadType));
    }

    /** Returns a handle for a dynamic family of typed topics keyed by {@code keyType}. */
    default <K, T> TopicFamily<K, T> topicFamily(String familyName, Class<K> keyType, TypeRef<T> payloadType) {
        return new TopicFamily<>(this, familyName, keyType, payloadType);
    }

    /** Returns a handle for a dynamic family of payload-less key topics keyed by {@code keyType}. */
    default <K> KeyTopicFamily<K> keyTopicFamily(String familyName, Class<K> keyType) {
        return new KeyTopicFamily<>(this, familyName, keyType);
    }

    /** Convenience shortcut for a {@link Year}-keyed typed topic family named {@code <familyName>-<year>}. */
    default <T> TopicFamily<Year, T> yearlyTopic(String familyName, Class<T> payloadType) {
        return topicFamily(familyName, Year.class, payloadType);
    }

    /** Convenience shortcut for a {@link Year}-keyed typed topic family named {@code <familyName>-<year>}. */
    default <T> TopicFamily<Year, T> yearlyTopic(String familyName, TypeRef<T> payloadType) {
        return topicFamily(familyName, Year.class, payloadType);
    }

    /** Convenience shortcut for a {@link Year}-keyed payload-less topic family named {@code <familyName>-<year>}. */
    default KeyTopicFamily<Year> yearlyKeyTopic(String familyName) {
        return keyTopicFamily(familyName, Year.class);
    }

    /** The Postgres schema Varde's tables live in ({@code varde} unless {@link Builder#schema} set another). */
    String schema();

    /**
     * Registers and activates a topic on this engine. Safe to call both before {@link #start()} and
     * while the engine is running; uses the same topic-persistence, routing, extension, and worker
     * startup path as builder-registered topics.
     */
    <T> void mountTopic(TopicRegistration<T> registration);

    /**
     * Unmounts a topic from this engine, gracefully draining its local worker threads (if any) up to
     * the engine's {@link Builder#shutdownDrainTimeout(Duration)} without affecting other topics.
     *
     * @return {@code true} if the topic was registered and unmounted, {@code false} if not registered
     */
    boolean unmountTopic(String topicName);

    /**
     * Unmounts a topic from this engine, gracefully draining its local worker threads (if any) up to
     * {@code drainTimeout} without affecting other topics.
     *
     * @return {@code true} if the topic was registered and unmounted, {@code false} if not registered
     */
    boolean unmountTopic(String topicName, Duration drainTimeout);

    /** Convenience overload for {@link #unmountTopic(String)}. */
    default boolean unmountTopic(TopicRef<?> topic) {
        return unmountTopic(Objects.requireNonNull(topic, "topic").name());
    }

    /** Convenience overload for {@link #unmountTopic(String, Duration)}. */
    default boolean unmountTopic(TopicRef<?> topic, Duration drainTimeout) {
        return unmountTopic(Objects.requireNonNull(topic, "topic").name(), drainTimeout);
    }

    /** Gracefully stops claiming, drains in-flight tasks, unregisters the node, and closes resources. */
    @Override
    void close();

    /** Explicit-connection pusher; never commits or rolls back the caller's connection. */
    interface Pusher {
        <T> PushResult push(TaskDraft<T> draft);

        /** Same chunking as {@link Varde#pushAll}; every chunk runs on this pusher's connection. */
        <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

        /**
         * Same as {@link Varde#pushBatch}, on this pusher's connection. On an auto-commit connection the
         * batch still commits as one transaction.
         */
        BatchResult pushBatch(BatchDraft batch);

        /** Same as {@link Varde#cancelPending}, on this pusher's connection. */
        int cancelPending(TopicRef<?> topic, String identifier);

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

    /**
     * Wraps {@code dataSource} so SQL statements written against the default {@code varde} schema are
     * transparently rewritten to {@code schema} (unchanged when {@code schema} is {@code "varde"}).
     * Useful for extensions and companion modules that store tables alongside Varde.
     */
    static DataSource schemaDataSource(DataSource dataSource, String schema) {
        return SqlSchema.of(schema).wrap(Objects.requireNonNull(dataSource, "dataSource"));
    }

    final class Builder {
        private final DataSource dataSource;
        private @Nullable DataSource heartbeatDataSource;
        private String nodeName = defaultNodeName();
        private boolean migrateSchema = true;
        private boolean managePartitions = true;
        private @Nullable DataSource maintenanceDataSource;
        private Duration reindexInterval = Duration.ofDays(1);
        private double reindexBloatThreshold = 0.3;
        private boolean listenNotifications = true;
        private boolean processingEnabled = true;
        private final List<String> includeTopics = new ArrayList<>();
        private final List<String> excludeTopics = new ArrayList<>();
        private final Map<String, List<UnaryOperator<TopicOptions>>> topicOverrides = new LinkedHashMap<>();
        private Duration heartbeatInterval = Duration.ofSeconds(5);
        private Duration nodeLease = Duration.ofSeconds(30);
        private Duration nodeRetention = Duration.ofDays(7);
        private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
        private int maxDbInFlight = 16;
        private int maxPayloadBytes = 0;
        private TransactionBinding transactionBinding = TransactionBinding.NONE;
        private SqlSchema schema = SqlSchema.DEFAULT;
        private Supplier<Duration> clockOffsetSupplier = () -> Duration.ZERO;
        private final List<VardeObserver> observers = new ArrayList<>();
        private final List<VardeAdminObserver> adminObservers = new ArrayList<>();
        private Supplier<@Nullable String> adminActorResolver = () -> null;
        private final List<TopicExtension> extensions = new ArrayList<>();
        private final List<BatchContextRegistration<?>> batchContexts = new ArrayList<>();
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

        /**
         * Connection source for maintenance DDL that cannot run inside a transaction and may run for minutes
         * ({@code REINDEX INDEX CONCURRENTLY}, {@code DETACH PARTITION CONCURRENTLY}). Defaults to the main
         * {@code DataSource}.
         *
         * <p>Behind PgBouncer in transaction mode, point this at a direct or session-mode connection: a
         * pooler's {@code query_timeout} or the server's {@code statement_timeout} can cancel a long
         * rebuild. A cancelled rebuild is harmless (the original index stays, and the leftover is dropped),
         * but it never finishes.
         */
        public Builder maintenanceDataSource(@Nullable DataSource maintenanceDataSource) {
            this.maintenanceDataSource = maintenanceDataSource;
            return this;
        }

        /**
         * Postgres schema for Varde's tables (default {@code varde}): a lower-case unquoted identifier
         * of at most 51 characters. Engines with different schemas share nothing: not tables, not
         * advisory locks, not the {@code NOTIFY} channel. So several isolated instances (per tenant,
         * per team, or parallel test runs) can share one database. {@code migrateSchema(true)} creates
         * the schema. To apply the DDL yourself, render the scripts for the schema first: see
         * {@code SchemaMigrator.script(SqlSchema)}.
         */
        public Builder schema(String schema) {
            this.schema = SqlSchema.of(schema);
            return this;
        }

        /**
         * How often to check {@code run_queue} indexes and rebuild bloated ones with
         * {@code REINDEX INDEX CONCURRENTLY} (default 1 day; {@link Duration#ZERO} disables it). Runs on one
         * node at a time, only on nodes with {@link #managePartitions(boolean)} enabled (it needs index
         * ownership). Invalid indexes, and leftovers of an interrupted rebuild, are always handled on a run.
         */
        public Builder reindexInterval(Duration reindexInterval) {
            Objects.requireNonNull(reindexInterval, "reindexInterval");
            if (reindexInterval.isNegative()) {
                throw new IllegalArgumentException("reindexInterval must be >= 0");
            }
            this.reindexInterval = reindexInterval;
            return this;
        }

        /**
         * Estimated dead-space fraction (0..1, default 0.3) at which an index of at least 8 MiB is rebuilt.
         */
        public Builder reindexBloatThreshold(double reindexBloatThreshold) {
            if (!(reindexBloatThreshold > 0.0 && reindexBloatThreshold < 1.0)) {
                throw new IllegalArgumentException("reindexBloatThreshold must be in (0, 1)");
            }
            this.reindexBloatThreshold = reindexBloatThreshold;
            return this;
        }

        public Builder listenNotifications(boolean listenNotifications) {
            this.listenNotifications = listenNotifications;
            return this;
        }

        /**
         * Enables or disables local task processing on this node. When {@code false}, this node
         * runs in push-only mode: schema migration, topic registration, {@link #push}, and
         * {@link #admin()} still work, while no topic workers, housekeeper, or {@code LISTEN}
         * loop start.
         */
        public Builder processingEnabled(boolean processingEnabled) {
            this.processingEnabled = processingEnabled;
            return this;
        }

        /**
         * Restricts local workers on this node to topics matching at least one pattern ({@code *}
         * matches any characters). Every pattern must match at least one registered topic or
         * {@link #build()} fails fast. Excluded topics stay registered for pushes.
         */
        public Builder includeTopics(Collection<String> patterns) {
            Objects.requireNonNull(patterns, "patterns");
            for (String p : patterns) {
                if (Objects.requireNonNull(p, "pattern").isBlank()) {
                    throw new IllegalArgumentException("includeTopics pattern must not be blank");
                }
                this.includeTopics.add(p);
            }
            return this;
        }

        /**
         * Prevents local workers on this node from claiming topics matching any pattern ({@code *}
         * matches any characters); wins over {@link #includeTopics}. Every pattern must match at
         * least one registered topic or {@link #build()} fails fast.
         */
        public Builder excludeTopics(Collection<String> patterns) {
            Objects.requireNonNull(patterns, "patterns");
            for (String p : patterns) {
                if (Objects.requireNonNull(p, "pattern").isBlank()) {
                    throw new IllegalArgumentException("excludeTopics pattern must not be blank");
                }
                this.excludeTopics.add(p);
            }
            return this;
        }

        /**
         * Applies a post-registration override to a topic's {@link TopicOptions} (e.g. from
         * environment YAML). Fails fast in {@link #build()} if {@code topicName} was not registered.
         */
        public Builder overrideTopicOptions(String topicName, UnaryOperator<TopicOptions> override) {
            Objects.requireNonNull(topicName, "topicName");
            Objects.requireNonNull(override, "override");
            this.topicOverrides.computeIfAbsent(topicName, _ -> new ArrayList<>()).add(override);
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

        /**
         * How long a stopped (or lease-expired) node row is kept in {@code varde.node} before housekeeping
         * deletes it. Rows still referenced by a claimed task are never deleted. Default 7 days.
         */
        public Builder nodeRetention(Duration nodeRetention) {
            Objects.requireNonNull(nodeRetention, "nodeRetention");
            if (nodeRetention.isNegative()) {
                throw new IllegalArgumentException("nodeRetention must be >= 0");
            }
            this.nodeRetention = nodeRetention;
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

        /** Test-only hook supplying a simulated offset added to Postgres server time. */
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

        /** Registers an audit observer notified after every mutating {@link VardeAdmin} operation. */
        public Builder adminObserver(VardeAdminObserver observer) {
            this.adminObservers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        /**
         * Resolves the default actor identity recorded in {@link VardeAdminObserver.Event#actor()} when
         * {@link VardeAdmin#withActor(String)} is not used (for example from a security context or MDC).
         */
        public Builder adminActorResolver(Supplier<@Nullable String> resolver) {
            this.adminActorResolver = Objects.requireNonNull(resolver, "resolver");
            return this;
        }

        /**
         * Registers a topic-scoped JVM extension (pre-claim gate, task/batch interceptor, lifecycle).
         * Extensions execute in registration order (first registered = outermost interceptor and first
         * claim gate) and close in reverse order.
         */
        public Builder extension(TopicExtension extension) {
            Objects.requireNonNull(extension, "extension");
            String name = extension.name();
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("TopicExtension name must not be blank");
            }
            this.extensions.add(extension);
            return this;
        }

        /**
         * Registers a per-batch context plugin ({@link BatchContextRegistration}) that is automatically
         * attached to every matching {@link Pipeline} / {@link #topicPipeline} topic at build time.
         * Contexts are created in registration order, bound into each batch's supplement before steps
         * run, applied in order after steps finish, and closed in reverse order.
         */
        public Builder batchContext(BatchContextRegistration<?> registration) {
            this.batchContexts.add(Objects.requireNonNull(registration, "registration"));
            return this;
        }

        /** Applies a reusable module or topic configurer (e.g. {@code VardeFeeds}) to this builder. */
        public Builder configure(Consumer<? super Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer").accept(this);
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
         * Registers a topic backed by a {@link Pipeline.Fragment} whose open {@link io.github.khopland.varde.steps.BatchKey}
         * requirements are satisfied by matching {@link #batchContext} registrations at {@link #build()} time.
         */
        public <T> Builder topicPipeline(TopicRef<T> ref, Pipeline.Fragment<T> fragment) {
            return topicPipeline(ref, TopicOptions.defaults(), fragment);
        }

        /**
         * Registers a topic backed by a {@link Pipeline.Fragment} whose open {@link io.github.khopland.varde.steps.BatchKey}
         * requirements are satisfied by matching {@link #batchContext} registrations at {@link #build()} time.
         */
        public <T> Builder topicPipeline(TopicRef<T> ref, TopicOptions options, Pipeline.Fragment<T> fragment) {
            Objects.requireNonNull(ref, "ref");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(fragment, "fragment");
            if (topics.containsKey(ref.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + ref.name());
            }
            topics.put(ref.name(), new TopicRegistration<>(ref, options, null, new PendingFragmentHandler<>(fragment)));
            return this;
        }

        /** Registers a standalone {@link TopicRegistration} descriptor (also used by Spring {@code @Bean} discovery). */
        public <T> Builder topic(TopicRegistration<T> registration) {
            Objects.requireNonNull(registration, "registration");
            if (topics.containsKey(registration.ref().name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + registration.ref().name());
            }
            topics.put(registration.ref().name(), registration);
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

            // Apply and validate topic overrides (fail fast on typos / unknown topics)
            Map<String, TopicRegistration<?>> resolved = new LinkedHashMap<>(topics);
            for (Map.Entry<String, List<UnaryOperator<TopicOptions>>> entry : topicOverrides.entrySet()) {
                String name = entry.getKey();
                TopicRegistration<?> existing = resolved.get(name);
                if (existing == null) {
                    throw new IllegalArgumentException(
                        "Cannot override options for unregistered topic '" + name + "' (registered: " + resolved.keySet() + ")");
                }
                TopicOptions updated = existing.options();
                if (updated == null) {
                    throw new IllegalArgumentException(
                        "Cannot override options for non-owning producer topic '" + name + "'");
                }
                for (UnaryOperator<TopicOptions> fn : entry.getValue()) {
                    updated = Objects.requireNonNull(fn.apply(updated), "TopicOptions override returned null for " + name);
                }
                resolved.put(name, existing.withOptions(updated));
            }

            // Bind matching BatchContextRegistrations to Pipeline / Pipeline.Fragment topics
            for (Map.Entry<String, TopicRegistration<?>> entry : resolved.entrySet()) {
                TopicRegistration<?> reg = entry.getValue();
                if (reg.batchHandler() != null && reg.options() != null) {
                    entry.setValue(bindBatchContexts(reg, batchContexts));
                }
            }

            // Resolve and validate include/exclude topic routing patterns (fail fast on unmatched patterns)
            Set<String> allNames = resolved.keySet();
            List<Pattern> includeRegexes = compileAndValidatePatterns("include", includeTopics, allNames);
            List<Pattern> excludeRegexes = compileAndValidatePatterns("exclude", excludeTopics, allNames);

            List<BatchContextRegistration<?>> immutableBatchContexts = List.copyOf(batchContexts);
            UnaryOperator<TopicRegistration<?>> batchContextBinder = reg -> bindBatchContexts(reg, immutableBatchContexts);

            List<PayloadCodecs> allCodecs = new ArrayList<>(codecResolvers);
            allCodecs.add(PayloadCodecs.builtIn());
            return new VardeEngine(
                dataSource,
                heartbeatDataSource != null ? heartbeatDataSource : dataSource,
                nodeName,
                migrateSchema,
                managePartitions,
                maintenanceDataSource != null ? maintenanceDataSource : dataSource,
                reindexInterval,
                reindexBloatThreshold,
                listenNotifications,
                processingEnabled,
                List.copyOf(includeRegexes),
                List.copyOf(excludeRegexes),
                batchContextBinder,
                heartbeatInterval,
                nodeLease,
                nodeRetention,
                shutdownDrainTimeout,
                maxDbInFlight,
                maxPayloadBytes,
                transactionBinding,
                clockOffsetSupplier,
                VardeObserver.composite(observers),
                VardeAdminObserver.composite(adminObservers),
                adminActorResolver,
                List.copyOf(extensions),
                PayloadCodecs.chain(allCodecs),
                List.copyOf(resolved.values()),
                schema
            );
        }

        private static List<Pattern> compileAndValidatePatterns(String kind, List<String> globs, Set<String> registered) {
            if (globs.isEmpty()) {
                return List.of();
            }
            List<Pattern> compiled = new ArrayList<>(globs.size());
            for (String glob : globs) {
                Pattern pattern = compileGlob(glob);
                boolean matched = false;
                for (String topic : registered) {
                    if (pattern.matcher(topic).matches()) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) {
                    throw new IllegalArgumentException(
                        "Topic processing " + kind + " pattern '" + glob + "' matched no registered topic (registered: " + registered + ")");
                }
                compiled.add(pattern);
            }
            return compiled;
        }

        private static Pattern compileGlob(String glob) {
            StringBuilder regex = new StringBuilder("^");
            int start = 0;
            for (int i = 0; i < glob.length(); i++) {
                if (glob.charAt(i) == '*') {
                    if (i > start) {
                        regex.append(Pattern.quote(glob.substring(start, i)));
                    }
                    regex.append(".*");
                    start = i + 1;
                }
            }
            if (start < glob.length()) {
                regex.append(Pattern.quote(glob.substring(start)));
            }
            regex.append("$");
            return Pattern.compile(regex.toString());
        }

        private static <T> TopicRegistration<T> bindBatchContexts(
            TopicRegistration<T> reg,
            List<BatchContextRegistration<?>> allContexts
        ) {
            BatchHandler<T> handler = reg.batchHandler();
            TopicOptions options = reg.options();
            if (handler == null || options == null) {
                return reg;
            }
            List<BatchContextRegistration<?>> matching = new ArrayList<>();
            for (BatchContextRegistration<?> ctx : allContexts) {
                if (ctx.appliesTo(reg.ref().name(), options)) {
                    matching.add(ctx);
                }
            }
            if (handler instanceof PendingFragmentHandler<T> pending) {
                Pipeline<T> bound = pending.fragment.withContexts(matching);
                return new TopicRegistration<>(reg.ref(), options, null, bound);
            }
            if (!matching.isEmpty() && handler instanceof Pipeline<T> pipeline) {
                return new TopicRegistration<>(reg.ref(), options, null, pipeline.withAdditionalContexts(matching));
            }
            return reg;
        }

        private static final class PendingFragmentHandler<T> implements BatchHandler<T> {
            final Pipeline.Fragment<T> fragment;

            PendingFragmentHandler(Pipeline.Fragment<T> fragment) {
                this.fragment = fragment;
            }

            @Override
            public Map<Long, Decision> handle(List<Task<T>> batch) {
                throw new IllegalStateException("PendingFragmentHandler must be resolved during Varde.Builder.build()");
            }
        }

        private static String defaultNodeName() {
            return "varde-" + ProcessHandle.current().pid();
        }
    }

    /**
     * Standalone topic registration descriptor that can be declared as a Spring {@code @Bean} (auto-discovered
     * by {@code varde-spring-boot-starter}) or passed to {@link Builder#topic(TopicRegistration)}.
     */
    public record TopicRegistration<T>(
        TopicRef<T> ref,
        @Nullable TopicOptions options,
        @Nullable TaskHandler<T> singleHandler,
        @Nullable BatchHandler<T> batchHandler
    ) {
        public TopicRegistration {
            Objects.requireNonNull(ref, "ref");
            if (singleHandler != null && batchHandler != null) {
                throw new IllegalArgumentException("TopicRegistration cannot have both singleHandler and batchHandler");
            }
        }

        public static <T> TopicRegistration<T> of(TopicRef<T> ref, TaskHandler<T> handler) {
            return of(ref, TopicOptions.defaults(), handler);
        }

        public static <T> TopicRegistration<T> of(TopicRef<T> ref, TopicOptions options, TaskHandler<T> handler) {
            return new TopicRegistration<>(
                Objects.requireNonNull(ref, "ref"),
                Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(handler, "handler"),
                null);
        }

        public static <T> TopicRegistration<T> batch(TopicRef<T> ref, TopicOptions options, BatchHandler<T> handler) {
            return new TopicRegistration<>(
                Objects.requireNonNull(ref, "ref"),
                Objects.requireNonNull(options, "options"),
                null,
                Objects.requireNonNull(handler, "handler"));
        }

        public static <T> TopicRegistration<T> pipeline(
            TopicRef<T> ref,
            TopicOptions options,
            Pipeline.Fragment<T> fragment
        ) {
            Objects.requireNonNull(fragment, "fragment");
            return new TopicRegistration<>(
                Objects.requireNonNull(ref, "ref"),
                Objects.requireNonNull(options, "options"),
                null,
                new Builder.PendingFragmentHandler<>(fragment));
        }

        public static <T> TopicRegistration<T> producerOnly(TopicRef<T> ref) {
            return new TopicRegistration<>(Objects.requireNonNull(ref, "ref"), null, null, null);
        }

        public boolean hasWorker() {
            return singleHandler != null || batchHandler != null;
        }

        /** True when this registration declares and owns the topic's persisted settings. */
        public boolean ownsSettings() {
            return options != null;
        }

        TopicRegistration<T> withOptions(TopicOptions updated) {
            return new TopicRegistration<>(ref, updated, singleHandler, batchHandler);
        }
    }
}
