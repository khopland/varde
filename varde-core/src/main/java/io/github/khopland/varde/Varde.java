package io.github.khopland.varde;

import io.github.khopland.varde.extension.ClaimContextRegistration;
import io.github.khopland.varde.extension.ClaimContext;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;

import io.github.khopland.varde.engine.Debugger;
import io.github.khopland.varde.engine.SqlSchema;
import io.github.khopland.varde.engine.EngineConfig;
import io.github.khopland.varde.engine.PropagatedHeaders;
import io.github.khopland.varde.engine.VardeEngine;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/**
 * Entry point for pushing tasks, running virtual-thread workers, and administering topics.
 */
public interface Varde extends AutoCloseable {

    /**
     * Freezes pre-start topic registrations, applies option defaults/overrides, validates
     * configuration fail-fast, runs schema migration (if enabled), registers this node, and starts
     * heartbeats, housekeeper, extensions, and workers. Does nothing if this node runs already, and starts it
     * again after a {@link #close()}, as a new node with the same topics.
     */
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

    /** Detailed health snapshot including topic config drift and extension diagnostics. */
    VardeHealth health();

    /**
     * Enqueues a single task directly to the database, joining the active {@link TransactionBinding} if one exists.
     *
     * <p>Unlike the {@link TopicRef} shortcuts ({@link #push(TopicRef, String, Object)}) and {@link Topic} handles,
     * this method never stages onto an active {@link TopicScope}. Inside a handler, use {@link Task#push(TaskDraft)}
     * (or the {@link TopicRef} / {@link Topic} shortcuts) to stage downstream tasks onto the current task.
     */
    <T> PushResult push(TaskDraft<T> draft);

    /**
     * Enqueues a batch of tasks on the same topic directly to the database in one transaction (the caller's, if one is
     * bound). Large batches are sent in chunks of up to 1,000 drafts per statement, all on the same connection, so the
     * batch still commits or rolls back as a whole. Every draft is encoded and validated before the first chunk is
     * sent. Results are in draft order.
     *
     * <p>Never stages onto an active {@link TopicScope}; inside a handler, use {@link Task#pushAll(List)} or
     * {@link Topic#pushAll} to stage downstream tasks onto the current task.
     */
    <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

    // -----------------------------------------------------------------------
    // Typed TopicRef push & cancel shortcuts (TopicScope-aware)
    // -----------------------------------------------------------------------

    /**
     * Enqueues a task on {@code topic} with {@link Insertion#APPEND}. Automatically stages onto
     * the active {@link TopicScope} task when called inside a handler (returning {@code null}).
     */
    default <T> @Nullable PushResult push(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return topic(topic).push(identifier, payload);
    }

    /** Enqueues a payload-less key-only task on {@code topic} with {@link Insertion#APPEND}. */
    default @Nullable PushResult push(TopicRef<Void> topic, String identifier) {
        return topic(topic).push(identifier);
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}. */
    default <T> @Nullable PushResult replace(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return topic(topic).replace(identifier, payload);
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#REPLACE}. */
    default @Nullable PushResult replace(TopicRef<Void> topic, String identifier) {
        return topic(topic).replace(identifier);
    }

    /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}. */
    default <T> @Nullable PushResult coalesce(TopicRef<T> topic, String identifier, @Nullable T payload) {
        return topic(topic).coalesce(identifier, payload);
    }

    /** Enqueues a key-only task on {@code topic} with {@link Insertion#COALESCE}. */
    default @Nullable PushResult coalesce(TopicRef<Void> topic, String identifier) {
        return topic(topic).coalesce(identifier);
    }

    /**
     * Enqueues a task on {@code topic} with {@link Insertion#COALESCE}, invoking {@code merge} with
     * {@code (existing, incoming)} to combine payloads when a never-claimed coalescable task for
     * {@code identifier} is already waiting. Automatically stages onto the active {@link TopicScope} task
     * when called inside a handler (returning {@code null}).
     */
    default <T> @Nullable PushResult coalesce(
        TopicRef<T> topic,
        String identifier,
        @Nullable T incoming,
        BinaryOperator<@Nullable T> merge
    ) {
        return topic(topic).coalesce(identifier, incoming, merge);
    }

    /**
     * Starts a task draft on {@code topic} to push with more options (delay, headers, dedup key, etc.).
     * Automatically stages onto the active {@link TopicScope} task when called inside a handler
     * (returning {@code null} on push).
     */
    default <T> Topic.DraftBuilder<T, @Nullable PushResult> draft(TopicRef<T> topic, String identifier) {
        return topic(topic).draft(identifier);
    }

    /**
     * Starts a task draft on {@code topic} with {@code payload} to push with more options (delay, headers,
     * dedup key, etc.). Automatically stages onto the active {@link TopicScope} task when called inside a
     * handler (returning {@code null} on push).
     */
    default <T> Topic.DraftBuilder<T, @Nullable PushResult> draft(
        TopicRef<T> topic,
        String identifier,
        @Nullable T payload
    ) {
        return topic(topic).draft(identifier, payload);
    }

    /**
     * Cancels every waiting, never-claimed task for {@code identifier} on {@code topic}, joining the
     * active {@link TransactionBinding} if one exists.
     */
    default int cancelPending(TopicRef<?> topic, String identifier) {
        return cancelPending(Objects.requireNonNull(topic, "topic").name(), identifier);
    }

    /**
     * Cancels every waiting, never-claimed task for {@code identifier} on {@code topicName}, joining
     * the active {@link TransactionBinding} if one exists.
     *
     * @return the number of tasks cancelled (0 if the topic does not exist)
     */
    int cancelPending(String topicName, String identifier);

    /**
     * Gives a signal to each unfinished task of {@code identifier} on the signal's topic, joining the active
     * {@link TransactionBinding} if one exists. A task that {@link Decision#waitFor waits} for it runs again at once. Any other
     * keeps it, in case it waits for it later, so a signal may come before the task gets that far.
     *
     * <p>A task keeps the latest value of each signal. A signal comes too late for a task that has waited for it until the timeout.
     * It does so too for a task that has finished, and too early for one that has not been pushed.
     *
     * <p>It locks the tasks until the transaction ends, so a task that is just running can't finish before that.
     *
     * @param value no larger than 48 kB when encoded
     * @return how many tasks got it. With 0, nobody will ever see the signal, so decide what that means: refund a payment
     *     that came too late, say
     */
    <S> int signal(SignalRef<S> signal, String identifier, @Nullable S value);

    /** {@link #signal(SignalRef, String, Object)} without a value. */
    default int signal(SignalRef<Void> signal, String identifier) {
        return signal(signal, identifier, null);
    }

    /** Returns a lightweight executable producer handle for {@code topic}. */
    default <T> Topic<T> topic(TopicRef<T> topic) {
        Objects.requireNonNull(topic, "topic");
        return new Topic<>(this, topic.name(), topic.payloadType());
    }

    /** Returns a lightweight executable producer handle for {@code topicName} with {@code payloadType}. */
    default <T> Topic<T> topic(String topicName, Class<T> payloadType) {
        return topic(TopicRef.of(topicName, payloadType));
    }

    /** Returns a lightweight executable producer handle for {@code topicName} with {@code payloadType}. */
    default <T> Topic<T> topic(String topicName, TypeRef<T> payloadType) {
        return topic(TopicRef.of(topicName, payloadType));
    }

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
     * Fan-in batches: groups of tasks that push one {@code onComplete} task once all of them have finished. Joins the
     * active {@link TransactionBinding} transaction when there is one.
     */
    Batches batches();

    /** The Postgres schema Varde's tables live in ({@code varde} unless {@link Builder#schema} set another). */
    String schema();

    /** Names of topics registered on this node (read-only snapshot, no database query). */
    default Set<String> registeredTopics() {
        return Set.of();
    }

    // -----------------------------------------------------------------------
    // Pre-start handler registration (frozen on start())
    // -----------------------------------------------------------------------

    /** Registers a {@link TopicHandler} before {@link #start()}. */
    default <T> void register(TopicHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        register(handler.topic(), handler::configure, handler::handle);
    }

    /** Registers a {@link BatchTopicHandler} before {@link #start()}. */
    default <T> void register(BatchTopicHandler<T> handler) {
        Objects.requireNonNull(handler, "handler");
        registerBatch(handler.topic(), handler::configure, handler.asBatchHandler());
    }

    /** Registers a single-task handler for {@code topic} with default {@link TopicOptions} before {@link #start()}. */
    default <T> void register(TopicRef<T> topic, TaskHandler<T> handler) {
        register(topic, _ -> {}, handler);
    }

    /** Registers a single-task handler for {@code topic} with customized {@link TopicOptions} before {@link #start()}. */
    default <T> void register(TopicRef<T> topic, Consumer<TopicOptions.Builder> options, TaskHandler<T> handler) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        registerInternal(InternalTopic.configured(topic.name(), topic.payloadType(), options, handler));
    }

    /** Registers a batch handler for {@code topic} with default {@link TopicOptions} before {@link #start()}. */
    default <T> void registerBatch(TopicRef<T> topic, BatchHandler<T> handler) {
        registerBatch(topic, _ -> {}, handler);
    }

    /** Registers a batch handler for {@code topic} with customized {@link TopicOptions} before {@link #start()}. */
    default <T> void registerBatch(TopicRef<T> topic, Consumer<TopicOptions.Builder> options, BatchHandler<T> handler) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(handler, "handler");
        registerInternal(new InternalTopic<>(topic.name(), topic.payloadType(), null, options, null, handler));
    }

    /**
     * Registers a non-owning producer-only topic before {@link #start()} (no local worker threads,
     * skips config drift checks).
     */
    default void registerProducer(TopicRef<?> topic) {
        Objects.requireNonNull(topic, "topic");
        registerInternal(InternalTopic.producerOnly(topic.name(), topic.payloadType(), null));
    }

    /**
     * Registers an owning producer-only topic before {@link #start()} (no local worker threads,
     * declares and enforces persisted {@link TopicOptions}).
     */
    default void registerProducer(TopicRef<?> topic, Consumer<TopicOptions.Builder> options) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        registerInternal(new InternalTopic<>(topic.name(), topic.payloadType(), null, options, null, null));
    }

    /**
     * Internal/SPI hook for companion modules to register
     * framework-managed topics before {@link #start()}.
     */
    <T> void registerInternal(InternalTopic<T> topic);

    /** Gracefully stops claiming, drains in-flight tasks, unregisters the node, and closes resources. */
    @Override
    void close();

    /** Explicit-connection pusher; never commits or rolls back the caller's connection. */
    interface Pusher {
        <T> PushResult push(TaskDraft<T> draft);

        /** Same chunking as {@link Varde#pushAll}; every chunk runs on this pusher's connection. */
        <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts);

        /** Enqueues a task on {@code topic} with {@link Insertion#APPEND}, on this pusher's connection. */
        default <T> PushResult push(TopicRef<T> topic, String identifier, @Nullable T payload) {
            return push(TaskDraft.of(topic, identifier, payload));
        }

        /** Enqueues a payload-less key-only task on {@code topic} with {@link Insertion#APPEND}, on this pusher's connection. */
        default PushResult push(TopicRef<Void> topic, String identifier) {
            return push(TaskDraft.of(topic, identifier));
        }

        /** Enqueues a task on {@code topic} with {@link Insertion#REPLACE}, on this pusher's connection. */
        default <T> PushResult replace(TopicRef<T> topic, String identifier, @Nullable T payload) {
            return push(TaskDraft.builder(topic, identifier).payload(payload).replace().build());
        }

        /** Enqueues a key-only task on {@code topic} with {@link Insertion#REPLACE}, on this pusher's connection. */
        default PushResult replace(TopicRef<Void> topic, String identifier) {
            return push(TaskDraft.builder(topic, identifier).replace().build());
        }

        /** Enqueues a task on {@code topic} with {@link Insertion#COALESCE}, on this pusher's connection. */
        default <T> PushResult coalesce(TopicRef<T> topic, String identifier, @Nullable T payload) {
            return push(TaskDraft.builder(topic, identifier).payload(payload).coalesce().build());
        }

        /** Enqueues a key-only task on {@code topic} with {@link Insertion#COALESCE}, on this pusher's connection. */
        default PushResult coalesce(TopicRef<Void> topic, String identifier) {
            return push(TaskDraft.builder(topic, identifier).coalesce().build());
        }

        /**
         * Enqueues a task on {@code topic} with {@link Insertion#COALESCE}, invoking {@code merge} with
         * {@code (existing, incoming)} when a never-claimed coalescable task for {@code identifier} is already
         * waiting, on this pusher's connection.
         */
        default <T> PushResult coalesce(
            TopicRef<T> topic,
            String identifier,
            @Nullable T incoming,
            BinaryOperator<@Nullable T> merge
        ) {
            return push(TaskDraft.builder(topic, identifier).payload(incoming).coalesce(merge).build());
        }

        /** Starts a task draft on {@code topic} bound to this pusher's connection, to push with more options. */
        default <T> Topic.DraftBuilder<T, PushResult> draft(TopicRef<T> topic, String identifier) {
            Objects.requireNonNull(topic, "topic");
            return new Topic.ConnectionPusher<>(topic.name(), topic.payloadType(), this).draft(identifier);
        }

        /**
         * Starts a task draft on {@code topic} with {@code payload} bound to this pusher's connection,
         * to push with more options.
         */
        default <T> Topic.DraftBuilder<T, PushResult> draft(TopicRef<T> topic, String identifier, @Nullable T payload) {
            Objects.requireNonNull(topic, "topic");
            return new Topic.ConnectionPusher<>(topic.name(), topic.payloadType(), this).draft(identifier, payload);
        }

        /** Same as {@link Varde#cancelPending(TopicRef, String)}, on this pusher's connection. */
        default int cancelPending(TopicRef<?> topic, String identifier) {
            return cancelPending(Objects.requireNonNull(topic, "topic").name(), identifier);
        }

        /** Same as {@link Varde#cancelPending(String, String)}, on this pusher's connection. */
        int cancelPending(String topicName, String identifier);

        /** Same as {@link Varde#signal(SignalRef, String, Object)}, on this pusher's connection. */
        <S> int signal(SignalRef<S> signal, String identifier, @Nullable S value);

        /** Same as {@link Varde#signal(SignalRef, String)}, on this pusher's connection. */
        default int signal(SignalRef<Void> signal, String identifier) {
            return signal(signal, identifier, null);
        }

        /**
         * {@link Varde#batches()} on this pusher's connection: opening, sealing and cancelling batches commit with the
         * caller's transaction, and {@link #afterCommit()} wakes the workers for any {@code onComplete} task pushed.
         */
        Batches batches();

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
        private boolean synchronousCommit = true;
        private boolean listenNotifications = true;
        private @Nullable String listenUrl;
        private boolean processingEnabled = true;
        private boolean startNewTopicsPaused = false;
        private final List<String> includeTopics = new ArrayList<>();
        private final List<String> excludeTopics = new ArrayList<>();
        private Consumer<TopicOptions.Builder> defaultTopicOptions = _ -> {};
        private final Map<String, List<UnaryOperator<TopicOptions>>> topicOverrides = new LinkedHashMap<>();
        private Duration heartbeatInterval = Duration.ofSeconds(5);
        private @Nullable Duration nodeLease;
        private @Nullable Boolean debugging;
        private Duration nodeRetention = Duration.ofDays(7);
        private Duration batchRetention = Duration.ofDays(30);
        private Duration adminHistoryRetention = Duration.ofDays(30);
        private Duration shutdownDrainTimeout = Duration.ofSeconds(30);
        private @Nullable Integer maxDbInFlight;
        private int maxPayloadBytes = 0;
        private @Nullable Long maxTotalQueueSize;
        private TransactionBinding transactionBinding = TransactionBinding.NONE;
        private Retention defaultRetention = Retention.defaults();
        private SqlSchema schema = SqlSchema.DEFAULT;
        private Supplier<Duration> clockOffsetSupplier = () -> Duration.ZERO;
        private final List<VardeObserver> observers = new ArrayList<>();
        private final List<RetentionPurgeCallback> globalPurgeCallbacks = new ArrayList<>();
        private final Map<String, List<RetentionPurgeCallback>> topicPurgeCallbacks = new LinkedHashMap<>();
        private final List<TopicExtension> extensions = new ArrayList<>();
        private final List<ClaimContextRegistration<?>> claimContexts = new ArrayList<>();
        private final List<PayloadCodecs> codecResolvers = new ArrayList<>();
        private final List<Consumer<Varde>> topics = new ArrayList<>();
        private final List<HeaderKey<?>> propagatedHeaders = new ArrayList<>();

        private Builder(DataSource dataSource) {
            this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        }

        /** Dedicated 1–2 connection pool for heartbeats, isolated from worker/producer pool saturation. */
        public Builder heartbeatDataSource(@Nullable DataSource heartbeatDataSource) {
            this.heartbeatDataSource = heartbeatDataSource;
            return this;
        }

        public Builder nodeName(String nodeName) {
            this.nodeName = Checks.notBlank(nodeName, "nodeName");
            return this;
        }

        /** Disable when Flyway, Liquibase, or DBAs apply schema migrations externally. */
        public Builder migrateSchema(boolean migrateSchema) {
            this.migrateSchema = migrateSchema;
            return this;
        }

        /**
         * Controls Postgres {@code synchronous_commit} for Varde-owned queue operations (default {@code true}).
         * Setting {@code false} applies {@code synchronous_commit = off} locally to Varde-owned transactions
         * and auto-commit statements (never leaking to pooled connections or caller-owned transactions),
         * trading strict WAL flush latency for higher throughput. Can be overridden per topic via
         * {@link TopicOptions.Builder#synchronousCommit(Boolean)}.
         */
        public Builder synchronousCommit(boolean synchronousCommit) {
            this.synchronousCommit = synchronousCommit;
            return this;
        }

        /**
         * Postgres schema for Varde's tables (default {@code varde}): a lower-case unquoted identifier
         * of at most 51 characters.
         */
        public Builder schema(String schema) {
            this.schema = SqlSchema.of(schema);
            return this;
        }

        /**
         * Whether nodes tell each other of new tasks with {@code LISTEN} and {@code NOTIFY} (default true). Without it, a node
         * finds what others push by polling.
         */
        public Builder listenNotifications(boolean listenNotifications) {
            this.listenNotifications = listenNotifications;
            return this;
        }

        /**
         * JDBC URL that each node opens its one {@code LISTEN} connection to, for when the data source connects to PgBouncer or
         * another pooler in transaction mode, which doesn't pass notifications on. Give the URL of Postgres itself. The user
         * and password of a HikariCP data source are used unless the URL has its own.
         */
        public Builder listenUrl(@Nullable String listenUrl) {
            this.listenUrl = listenUrl;
            return this;
        }

        /**
         * Makes this a producer-only node, as for a web tier whose tasks a separate worker deployment runs. It pushes tasks,
         * manages batches and serves {@link VardeAdmin}, but starts no workers, opens no {@code LISTEN} connection, writes no
         * row in {@code varde.node} and leaves housekeeping to the nodes that run tasks. Its {@link Varde#health()} says
         * {@link VardeHealth#producerOnly()}, and topics that no node handles don't make it {@code DEGRADED}. It can't be
         * combined with {@link #includeTopics(Collection)} or {@link #excludeTopics(Collection)}.
         */
        public Builder producerOnly() {
            this.processingEnabled = false;
            return this;
        }

        /**
         * When {@code true}, any topic inserted into {@code varde.topic} for the first time starts paused
         * until resumed via {@link TopicAdmin#resume}. Existing topics keep their current pause state.
         */
        public Builder startNewTopicsPaused(boolean startNewTopicsPaused) {
            this.startNewTopicsPaused = startNewTopicsPaused;
            return this;
        }

        /**
         * Runs only the topics that match one of the patterns, for a worker pool of their own: say {@code reports.*} on the
         * nodes for heavy work and {@code excludeTopics("reports.*")} on the others, from the same code. A pattern is a
         * topic's name, where {@code *} stands for any characters, so {@code mail.*} matches every topic whose name starts
         * with {@code mail.}. Each pattern must match a registered topic, or {@link Varde#start()} fails. The other topics
         * can still be pushed to, and their tasks are left to nodes that run them. {@code varde.node} and
         * {@link ClusterAdmin#nodes()} list which topics each node runs.
         */
        public Builder includeTopics(Collection<String> patterns) {
            patterns.forEach(pattern -> includeTopics.add(Checks.notBlank(pattern, "includeTopics pattern")));
            return this;
        }

        /** {@link #includeTopics(Collection)} for patterns that are written out. */
        public Builder includeTopics(String... patterns) {
            return includeTopics(List.of(patterns));
        }

        /**
         * Runs none of the topics that match one of the patterns, which are written as for {@link #includeTopics(Collection)}; wins over
         * that. Each pattern must match a registered topic, or {@link Varde#start()} fails.
         */
        public Builder excludeTopics(Collection<String> patterns) {
            patterns.forEach(pattern -> excludeTopics.add(Checks.notBlank(pattern, "excludeTopics pattern")));
            return this;
        }

        /** {@link #excludeTopics(Collection)} for patterns that are written out. */
        public Builder excludeTopics(String... patterns) {
            return excludeTopics(List.of(patterns));
        }

        /**
         * Customizes the engine-wide default {@link TopicOptions} applied to every handler before its
         * own {@code configure(TopicOptions.Builder)} hook and before per-topic overrides.
         */
        public Builder defaultTopicOptions(Consumer<TopicOptions.Builder> configurer) {
            defaultTopicOptions = defaultTopicOptions.andThen(configurer);
            return this;
        }

        /**
         * Applies a post-registration override to a topic's {@link TopicOptions} (e.g. from
         * environment YAML). Fails fast in {@link Varde#start()} if {@code topicName} was not registered.
         */
        public Builder overrideTopicOptions(String topicName, UnaryOperator<TopicOptions> override) {
            Objects.requireNonNull(topicName, "topicName");
            Objects.requireNonNull(override, "override");
            this.topicOverrides.computeIfAbsent(topicName, _ -> new ArrayList<>()).add(override);
            return this;
        }

        /**
         * Applies a post-registration override to {@code topic}'s {@link TopicOptions}. Fails fast
         * in {@link Varde#start()} if {@code topic} was not registered.
         */
        public Builder overrideTopicOptions(
            TopicRef<?> topic,
            Consumer<TopicOptions.Builder> override
        ) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(override, "override");
            return overrideTopicOptions(topic.name(), current -> {
                TopicOptions.Builder b = current.toBuilder();
                override.accept(b);
                return b.build();
            });
        }

        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = Checks.positive(heartbeatInterval, "heartbeatInterval");
            return this;
        }

        /** How long until other nodes take over the tasks of a node that is silent. Default 30 seconds. */
        public Builder nodeLease(Duration nodeLease) {
            this.nodeLease = Checks.positive(nodeLease, "nodeLease");
            return this;
        }

        /**
         * Whether this JVM is being debugged. A breakpoint also stops the heartbeats, so by default the node then has a lease of
         * five minutes, and handlers a {@linkplain TopicOptions#batchDeadline() batch deadline} of a day. What you set yourself stays.
         *
         * <p>Unless you say, it is so if the JVM was started by a debugger or waited for one, as from an IDE. A JVM that merely
         * has a debug port open does not count: if it crashed, its tasks would wait for all of those.
         */
        public Builder debugging(boolean debugging) {
            this.debugging = debugging;
            return this;
        }

        public Builder nodeRetention(Duration nodeRetention) {
            this.nodeRetention = Checks.notNegative(nodeRetention, "nodeRetention");
            return this;
        }

        /**
         * How long a batch's row ({@link Batches#get}) is kept after it completed or was cancelled; maintenance deletes
         * older ones. Default 30 days.
         */
        public Builder batchRetention(Duration batchRetention) {
            this.batchRetention = Checks.notNegative(batchRetention, "batchRetention");
            return this;
        }

        /**
         * How long {@link VardeAdmin#history()} tells who did what by hand. Default 30 days; with zero, nothing is written
         * down, and what is there is deleted.
         */
        public Builder adminHistoryRetention(Duration adminHistoryRetention) {
            this.adminHistoryRetention = Checks.notNegative(adminHistoryRetention, "adminHistoryRetention");
            return this;
        }

        public Builder shutdownDrainTimeout(Duration shutdownDrainTimeout) {
            this.shutdownDrainTimeout = Checks.notNegative(shutdownDrainTimeout, "shutdownDrainTimeout");
            return this;
        }

        /** How many database calls this node makes at once. Default 16, or the size of a HikariCP pool that is smaller. */
        public Builder maxDbInFlight(int maxDbInFlight) {
            Checks.atLeast(1, maxDbInFlight, "maxDbInFlight");
            this.maxDbInFlight = maxDbInFlight;
            return this;
        }

        /** Maximum encoded payload size in bytes allowed on any push; 0 (default) means unlimited. */
        public Builder maxPayloadBytes(int maxPayloadBytes) {
            Checks.atLeast(0, maxPayloadBytes, "maxPayloadBytes");
            this.maxPayloadBytes = maxPayloadBytes;
            return this;
        }

        public Builder transactionBinding(TransactionBinding transactionBinding) {
            this.transactionBinding = Objects.requireNonNull(transactionBinding, "transactionBinding");
            return this;
        }

        /**
         * Engine-wide default {@link Retention} applied to topics that do not specify an explicit
         * {@link TopicOptions.Builder#retention(Retention)}.
         */
        public Builder defaultRetention(Retention defaultRetention) {
            this.defaultRetention = Objects.requireNonNull(defaultRetention, "defaultRetention");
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

        /**
         * Hands these headers on: from a task to those it pushes, unless a draft sets the header itself. Those with a
         * {@linkplain HeaderKey#withMdcKey key for the MDC} are in the logging context while the task runs. Can be called
         * several times.
         */
        public Builder propagateHeaders(HeaderKey<?>... keys) {
            return propagateHeaders(List.of(keys));
        }

        /** {@link #propagateHeaders(HeaderKey[])} with a collection. */
        public Builder propagateHeaders(Collection<? extends HeaderKey<?>> keys) {
            this.propagatedHeaders.addAll(keys);
            return this;
        }

        public Builder observer(VardeObserver observer) {
            this.observers.add(Objects.requireNonNull(observer, "observer"));
            return this;
        }

        /** Registers a topic-scoped JVM extension (pre-claim gate, task/batch interceptor, lifecycle). */
        public Builder extension(TopicExtension extension) {
            Checks.notBlank(extension.name(), "TopicExtension name");
            this.extensions.add(extension);
            return this;
        }

        /** Registers a per-batch {@link ClaimContext} exposed via {@link Task#context(Class)}. */
        public Builder claimContext(ClaimContextRegistration<?> registration) {
            this.claimContexts.add(Objects.requireNonNull(registration, "registration"));
            return this;
        }

        /** Applies a reusable configurer to this builder. */
        public Builder configure(Consumer<? super Builder> configurer) {
            Objects.requireNonNull(configurer, "configurer").accept(this);
            return this;
        }

        /** Registers a single-task handler for {@code topic} with default {@link TopicOptions}. */
        public <T> Builder topic(TopicRef<T> topic, TaskHandler<T> handler) {
            return topic(topic, _ -> {}, handler);
        }

        /** Registers a single-task handler for {@code topic} with customized {@link TopicOptions}. */
        public <T> Builder topic(TopicRef<T> topic, Consumer<TopicOptions.Builder> options, TaskHandler<T> handler) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(handler, "handler");
            topics.add(varde -> varde.register(topic, options, handler));
            return this;
        }

        /** Registers a batch handler for {@code topic} with default {@link TopicOptions}. */
        public <T> Builder batchTopic(TopicRef<T> topic, BatchHandler<T> handler) {
            return batchTopic(topic, _ -> {}, handler);
        }

        /** Registers a batch handler for {@code topic} with customized {@link TopicOptions}. */
        public <T> Builder batchTopic(TopicRef<T> topic, Consumer<TopicOptions.Builder> options, BatchHandler<T> handler) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(handler, "handler");
            topics.add(varde -> varde.registerBatch(topic, options, handler));
            return this;
        }

        /** Registers a {@link TopicHandler}. */
        public Builder handler(TopicHandler<?> handler) {
            Objects.requireNonNull(handler, "handler");
            topics.add(varde -> varde.register(handler));
            return this;
        }

        /** Registers a {@link BatchTopicHandler}. */
        public Builder handler(BatchTopicHandler<?> handler) {
            Objects.requireNonNull(handler, "handler");
            topics.add(varde -> varde.register(handler));
            return this;
        }

        /** Registers a non-owning producer-only topic using a {@link TopicRef}. */
        public Builder producerTopic(TopicRef<?> topic) {
            Objects.requireNonNull(topic, "topic");
            topics.add(varde -> varde.registerProducer(topic));
            return this;
        }

        /** Registers an owning producer-only topic using a {@link TopicRef}. */
        public Builder producerTopic(TopicRef<?> topic, Consumer<TopicOptions.Builder> options) {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(options, "options");
            topics.add(varde -> varde.registerProducer(topic, options));
            return this;
        }

        /** Internal/SPI registration for companion modules. */
        public Builder internalTopic(InternalTopic<?> topic) {
            Objects.requireNonNull(topic, "topic");
            topics.add(varde -> varde.registerInternal(topic));
            return this;
        }

        /**
         * Registers a global transactional callback invoked inside Varde's retention purge transaction
         * for every non-empty batch of purged outcomes or expired dead letters.
         */
        public Builder retentionPurgeCallback(RetentionPurgeCallback callback) {
            this.globalPurgeCallbacks.add(Objects.requireNonNull(callback, "callback"));
            return this;
        }

        /**
         * Registers a topic-scoped transactional callback invoked inside Varde's retention purge
         * transaction when outcomes or expired dead letters of {@code topic} are purged.
         */
        public Builder retentionPurgeCallback(
            TopicRef<?> topic,
            RetentionPurgeCallback callback
        ) {
            return retentionPurgeCallback(Objects.requireNonNull(topic, "topic").name(), callback);
        }

        /**
         * Registers a topic-scoped transactional callback invoked inside Varde's retention purge
         * transaction when outcomes or expired dead letters of {@code topicName} are purged.
         */
        public Builder retentionPurgeCallback(String topicName, RetentionPurgeCallback callback) {
            Objects.requireNonNull(topicName, "topicName");
            Objects.requireNonNull(callback, "callback");
            this.topicPurgeCallbacks.computeIfAbsent(topicName, _ -> new ArrayList<>()).add(callback);
            return this;
        }

        /**
         * Maximum acceptable total live queue size ({@code ready + active + scheduled + suspended})
         * across all topics in {@code varde.run_queue}. When exceeded, {@link Varde#health()} reports
         * {@link VardeHealth.Status#DEGRADED} with a {@link VardeHealth.IssueKind#TOTAL_QUEUE_SIZE}
         * issue. Local to this node and not stored in {@code varde.topic}.
         */
        public Builder maxTotalQueueSize(long maxTotalQueueSize) {
            Checks.atLeast(0, maxTotalQueueSize, "maxTotalQueueSize");
            this.maxTotalQueueSize = maxTotalQueueSize;
            return this;
        }

        public Varde build() {
            boolean debugged = debugging != null ? debugging : Debugger.startedThisJvm();
            Duration lease = nodeLease != null ? nodeLease : debugged ? Debugger.NODE_LEASE : Duration.ofSeconds(30);
            if (lease.compareTo(heartbeatInterval.multipliedBy(2)) < 0) {
                throw new IllegalArgumentException("nodeLease must be at least 2x heartbeatInterval");
            }

            List<PayloadCodecs> allCodecs = new ArrayList<>(codecResolvers);
            allCodecs.add(PayloadCodecs.builtIn());
            List<VardeObserver> allObservers = new ArrayList<>(observers);
            VardeObserver headerObserver = HeaderMdcObserver.of(propagatedHeaders);
            if (headerObserver != null) {
                allObservers.add(headerObserver);
            }
            for (TopicExtension ext : extensions) {
                VardeObserver extObserver = ext.observer();
                if (extObserver != null) {
                    allObservers.add(extObserver);
                }
            }
            VardeEngine engine = new VardeEngine(new EngineConfig(
                dataSource,
                heartbeatDataSource != null ? heartbeatDataSource : dataSource,
                nodeName,
                migrateSchema,
                synchronousCommit,
                listenNotifications,
                listenUrl,
                processingEnabled,
                List.copyOf(includeTopics),
                List.copyOf(excludeTopics),
                defaultTopicOptions,
                topicOverrides,
                heartbeatInterval,
                lease,
                debugged,
                nodeRetention,
                batchRetention,
                adminHistoryRetention,
                shutdownDrainTimeout,
                maxDbInFlight,
                maxPayloadBytes,
                maxTotalQueueSize,
                transactionBinding,
                clockOffsetSupplier,
                VardeObserver.composite(allObservers),
                List.copyOf(globalPurgeCallbacks),
                topicPurgeCallbacks,
                List.copyOf(extensions),
                List.copyOf(claimContexts),
                PayloadCodecs.chain(allCodecs),
                PropagatedHeaders.of(propagatedHeaders),
                defaultRetention,
                startNewTopicsPaused,
                schema
            ));
            topics.forEach(topic -> topic.accept(engine));
            return engine;
        }

        private static String defaultNodeName() {
            return "varde-" + ProcessHandle.current().pid();
        }
    }
}
