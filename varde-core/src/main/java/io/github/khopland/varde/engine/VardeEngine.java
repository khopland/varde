package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.BatchTopicHandler;
import io.github.khopland.varde.Batches;
import io.github.khopland.varde.KeyTopicHandler;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.PipelineHandler;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.RetentionPurgeCallback;
import io.github.khopland.varde.SpecResolver;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicSpec;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Core Varde runtime engine: virtual-thread workers, dedicated heartbeat thread, strict DB
 * semaphore discipline, live-node orphan reconciliation, graceful drain, event-driven housekeeper,
 * and post-commit wake-ups.
 */
public final class VardeEngine implements Varde {

    static final Logger log = LoggerFactory.getLogger(VardeEngine.class);
    static final Duration MAX_SAFE_DELAY = Duration.ofDays(3650);
    static final Duration MAX_GATE_SLEEP = Duration.ofDays(1);
    static final int PURGE_BATCH = 5000;
    /**
     * Largest number of drafts sent to Postgres in one statement. Bigger {@code pushAll} calls are
     * split into chunks of this size on the same connection and transaction, so a 50,000-draft push
     * never builds giant bind arrays or one huge statement.
     */
    static final int PUSH_CHUNK_SIZE = 1000;

    final DataSource dataSource;
    /** The caller's DataSource, unwrapped: for pool introspection and the LISTEN connection. */
    final DataSource rawDataSource;
    final SqlSchema schema;
    final DataSource heartbeatDataSource;
    final String nodeName;
    final boolean migrateSchema;
    final boolean defaultSynchronousCommit;
    final DataSource maintenanceDataSource;
    final Duration reindexInterval;
    final double reindexBloatThreshold;
    final boolean listenNotifications;
    final boolean processingEnabled;
    final List<String> includeTopicGlobs;
    final List<String> excludeTopicGlobs;
    final Consumer<TopicOptions.Builder> defaultTopicOptions;
    final Map<String, List<UnaryOperator<TopicOptions>>> topicOverrides;
    volatile List<Pattern> includeTopicPatterns = List.of();
    volatile List<Pattern> excludeTopicPatterns = List.of();
    final Set<String> enabledWorkerTopics = ConcurrentHashMap.newKeySet();
    final Map<String, TopicOptions> activeWorkerTopicOptions = new ConcurrentHashMap<>();
    final Duration heartbeatInterval;
    final Duration nodeLease;
    final Duration nodeRetention;
    final Duration batchRetention;
    final Duration shutdownDrainTimeout;
    final int maxDbInFlight;
    final int maxPayloadBytes;
    final @Nullable Long maxTotalQueueSize;
    final Semaphore dbInFlight;
    final TransactionBinding transactionBinding;
    final Supplier<Duration> clockOffsetSupplier;
    final VardeObserver observer;
    final List<RetentionPurgeCallback> globalPurgeCallbacks;
    final Map<String, List<RetentionPurgeCallback>> topicPurgeCallbacks;
    /** False when no observer is configured, so the hot path builds no {@link TaskEvent}s. */
    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    final boolean eventsEnabled;
    final List<TopicExtension> extensions;
    final List<BatchContextRegistration<?>> batchContexts;
    /** Push interceptors per topic name, resolved on the first push to that topic. */
    final Map<String, List<PushInterceptor>> pushInterceptorsByTopic = new ConcurrentHashMap<>();
    final List<TopicExtension> startedExtensions = new CopyOnWriteArrayList<>();
    final PayloadCodecs codecs;
    final Retention defaultRetention;
    final boolean startNewTopicsPaused;
    final PostgresProtocol protocol;
    final EngineTestHooks testHooks;
    final EngineHealth healthReporter;
    final EngineLifecycle lifecycle;
    final Housekeeper housekeeper;
    final PushPath pushes;
    final EngineTx tx;

    /** Pre-start registrations accumulated until {@link #start()} freezes the topology. */
    final Map<String, InternalTopic<?>> pendingTopics = new LinkedHashMap<>();
    /** Frozen registrations populated on {@link #start()} and never mutated while running. */
    final Map<String, InternalTopic<?>> registrations = new ConcurrentHashMap<>();
    final ReentrantLock topicLifecycleLock = new ReentrantLock();

    final Map<String, Integer> topicIds = new ConcurrentHashMap<>();
    final Map<Integer, TopicWorker<?>> workersByTopicId = new ConcurrentHashMap<>();
    final Map<Long, ActiveTaskHandle<?>> activeTasks = new ConcurrentHashMap<>();
    /** M-10: Tracks every task claimed by this node from claim/prefetch return until AFTER DB commit returns. */
    final Set<Long> claimedInFlight = ConcurrentHashMap.newKeySet();
    final Map<Long, Integer> orphanCandidates = new ConcurrentHashMap<>();

    final AtomicBoolean started = new AtomicBoolean();
    /** Stops claiming new tasks while still allowing in-flight handlers to finish & commit (H3). */
    final AtomicBoolean draining = new AtomicBoolean();
    /** Set when graceful drain times out or is interrupted, right before interrupting workers. */
    final AtomicBoolean forceShutdown = new AtomicBoolean();
    /** Set only after in-flight handlers have drained (or timed out) to tear down heartbeats & pools. */
    final AtomicBoolean closed = new AtomicBoolean();
    final AtomicBoolean fenced = new AtomicBoolean();
    final AtomicBoolean lastHeartbeatOk = new AtomicBoolean();
    final AtomicReference<@Nullable Instant> lastHeartbeatAt = new AtomicReference<>();
    final AtomicLong lastHeartbeatSuccessNanos = new AtomicLong();
    final AtomicLong nodeId = new AtomicLong(-1);

    final ReentrantLock heartbeatLock = new ReentrantLock(true);
    final ReentrantLock housekeepExecLock = new ReentrantLock(true);
    final ReentrantLock housekeepLock = new ReentrantLock();
    final Condition housekeepWake = housekeepLock.newCondition();
    final AtomicLong housekeepEpoch = new AtomicLong();

    // Test hooks used by varde-junit's VardeTester (zero cost in production when unset)
    final AtomicReference<@Nullable Predicate<String>> testHoldTopic = new AtomicReference<>();
    /** Test hook: one-shot claims that pass a topic hold ({@code VardeTester.step}). */
    final ConcurrentHashMap<String, AtomicInteger> testStepPermits = new ConcurrentHashMap<>();
    /** Test hook: returns a failure to use instead of running the handler for one task, or null. */
    final AtomicReference<@Nullable Function<String, @Nullable Throwable>> testFailureInjector = new AtomicReference<>();
    final AtomicReference<@Nullable BiPredicate<String, List<Long>>> testLoseCommit = new AtomicReference<>();
    final List<PushCaptureListener> pushCaptureListeners = new CopyOnWriteArrayList<>();

    // H4: Dedicated single-thread platform executors — heartbeat is never shared with maintenance or NOTIFY
    @Nullable ScheduledExecutorService heartbeatScheduler;
    @Nullable ScheduledExecutorService maintenanceScheduler;
    @Nullable ScheduledExecutorService notifyScheduler;
    @Nullable ScheduledExecutorService deadlineScheduler;
    @Nullable ExecutorService workerExecutor;
    @Nullable WakeUpBus wakeUpBus;
    @Nullable Thread housekeeperThread;

    public VardeEngine(EngineConfig config) {
        this.schema = config.schema();
        this.defaultRetention = Objects.requireNonNull(config.defaultRetention(), "defaultRetention");
        this.startNewTopicsPaused = config.startNewTopicsPaused();
        this.testHooks = new EngineTestHooks(this);
        this.healthReporter = new EngineHealth(this);
        this.lifecycle = new EngineLifecycle(this);
        this.housekeeper = new Housekeeper(this);
        this.pushes = new PushPath(this);
        this.tx = new EngineTx(this);
        this.rawDataSource = config.dataSource();
        this.dataSource = SchemaJdbc.wrap(config.dataSource(), config.schema());
        this.heartbeatDataSource = SchemaJdbc.wrap(config.heartbeatDataSource(), config.schema());
        this.nodeName = config.nodeName();
        this.migrateSchema = config.migrateSchema();
        this.defaultSynchronousCommit = config.defaultSynchronousCommit();
        this.maintenanceDataSource = SchemaJdbc.wrap(config.maintenanceDataSource(), config.schema());
        this.reindexInterval = config.reindexInterval();
        this.reindexBloatThreshold = config.reindexBloatThreshold();
        this.listenNotifications = config.listenNotifications();
        this.processingEnabled = config.processingEnabled();
        this.includeTopicGlobs = List.copyOf(config.includeTopicGlobs());
        this.excludeTopicGlobs = List.copyOf(config.excludeTopicGlobs());
        this.defaultTopicOptions = Objects.requireNonNull(config.defaultTopicOptions(), "defaultTopicOptions");
        Map<String, List<UnaryOperator<TopicOptions>>> overridesCopy = new LinkedHashMap<>();
        config.topicOverrides().forEach((k, v) -> overridesCopy.put(k, List.copyOf(v)));
        this.topicOverrides = Collections.unmodifiableMap(overridesCopy);
        this.heartbeatInterval = config.heartbeatInterval();
        this.nodeLease = config.nodeLease();
        this.nodeRetention = config.nodeRetention();
        this.batchRetention = config.batchRetention();
        this.shutdownDrainTimeout = config.shutdownDrainTimeout();
        this.maxDbInFlight = config.maxDbInFlight();
        this.maxPayloadBytes = config.maxPayloadBytes();
        this.maxTotalQueueSize = config.maxTotalQueueSize();
        this.dbInFlight = new Semaphore(config.maxDbInFlight());
        this.transactionBinding = config.transactionBinding();
        this.clockOffsetSupplier = config.clockOffsetSupplier();
        this.observer = config.observer();
        this.globalPurgeCallbacks = List.copyOf(config.globalPurgeCallbacks());
        Map<String, List<RetentionPurgeCallback>> purgeCallbacksCopy = new LinkedHashMap<>();
        config.topicPurgeCallbacks().forEach((k, v) -> purgeCallbacksCopy.put(k, List.copyOf(v)));
        this.topicPurgeCallbacks = Collections.unmodifiableMap(purgeCallbacksCopy);
        this.eventsEnabled = !isNoop(config.observer());
        this.extensions = config.extensions();
        this.batchContexts = config.batchContexts();
        this.codecs = config.codecs();
        this.protocol = new PostgresProtocol(config.clockOffsetSupplier(), config.startNewTopicsPaused());
    }

    // -----------------------------------------------------------------------
    // Pre-start registration (frozen on start())
    // -----------------------------------------------------------------------

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void register(TopicSpec<?> handler) {
        Objects.requireNonNull(handler, "handler");
        Class<?> specClass = handler.topicSpec() != null ? handler.topicSpec() : handler.getClass();
        SpecResolver.TopicDescriptor<?> desc = SpecResolver.resolveTopicRaw(specClass);
        TaskHandler<?> single = null;
        BatchHandler<?> batch = null;
        Consumer<TopicOptions.Builder> configurer;
        switch (handler) {
            case TopicHandler h -> {
                single = task -> h.handle(task);
                configurer = h::configure;
            }
            case KeyTopicHandler h -> {
                single = task -> h.handle(task.identifier());
                configurer = h::configure;
            }
            case BatchTopicHandler h -> {
                batch = tasks -> h.handle(tasks);
                configurer = h::configure;
            }
            case PipelineHandler h -> {
                batch = Pipeline.of(h);
                configurer = h::configure;
            }
            default -> throw new IllegalArgumentException(
                handler.getClass().getName()
                    + " must implement TopicHandler, KeyTopicHandler, BatchTopicHandler, or PipelineHandler");
        }
        addPending(new InternalTopic(desc.name(), desc.payloadType(), null, configurer, single, batch));
    }

    @Override
    public void registerProducer(Class<? extends TopicSpec<?>> topic) {
        Objects.requireNonNull(topic, "topic");
        SpecResolver.TopicDescriptor<?> desc = SpecResolver.resolveTopicRaw(topic);
        addPending(InternalTopic.producerOnly(desc.name(), desc.payloadType(), null));
    }

    @Override
    public void registerProducer(
        Class<? extends TopicSpec<?>> topic,
        Consumer<TopicOptions.Builder> options
    ) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(options, "options");
        SpecResolver.TopicDescriptor<?> desc = SpecResolver.resolveTopicRaw(topic);
        addPending(new InternalTopic<>(desc.name(), desc.payloadType(), null, options, null, null));
    }

    @Override
    public <T> void registerInternal(InternalTopic<T> topic) {
        Objects.requireNonNull(topic, "topic");
        addPending(topic);
    }

    private void addPending(InternalTopic<?> pending) {
        topicLifecycleLock.lock();
        try {
            if (started.get()) {
                throw new IllegalStateException(
                    "Cannot register topic '" + pending.name() + "' after Varde has started");
            }
            if (pendingTopics.containsKey(pending.name())) {
                throw new IllegalArgumentException("Duplicate topic registration: " + pending.name());
            }
            pendingTopics.put(pending.name(), pending);
        } finally {
            topicLifecycleLock.unlock();
        }
    }

    /** Resolves a registration's final options: engine defaults, then its own configurer. */
    <T> InternalTopic<T> resolveOptions(InternalTopic<T> topic) {
        Consumer<TopicOptions.Builder> configurer = topic.configurer();
        if (configurer == null) {
            return applyDefaultRetention(topic);
        }
        TopicOptions.Builder builder = TopicOptions.builder();
        if (!defaultRetention.equals(Retention.defaults())) {
            builder.retention(defaultRetention);
        }
        defaultTopicOptions.accept(builder);
        configurer.accept(builder);
        return topic.withOptions(builder.build());
    }

    boolean synchronousCommitFor(String topicName) {
        InternalTopic<?> reg = registrations.get(topicName);
        if (reg != null && reg.options() != null && reg.options().synchronousCommit() != null) {
            return reg.options().synchronousCommit();
        }
        return defaultSynchronousCommit;
    }

    @SuppressWarnings("ReferenceEquality") // Retention.defaults() is a singleton sentinel for unset retention
    <T> InternalTopic<T> applyDefaultRetention(InternalTopic<T> reg) {
        TopicOptions opts = reg.options();
        if (opts == null || defaultRetention == Retention.defaults() || opts.retention() != Retention.defaults()) {
            return reg;
        }
        return reg.withOptions(opts.toBuilder().retention(defaultRetention).build());
    }

    @Override
    public void start() {
        lifecycle.start();
    }

    @Override
    public void close() {
        lifecycle.close();
    }

    Duration currentClockOffset() {
        Duration offset = clockOffsetSupplier.get();
        return offset != null ? offset : Duration.ZERO;
    }

    Instant engineNow() {
        Duration offset = currentClockOffset();
        return offset.isZero() ? Instant.now() : Instant.now().plus(offset);
    }

    @Override
    public boolean isRunning() {
        return started.get() && !draining.get() && !closed.get() && !healthReporter.isFenced();
    }

    /** True from {@link #start()} until {@link #close()}, even if fenced (L7: ensures Spring always calls stop()). */
    @Override
    public boolean isLifecycleActive() {
        return started.get() && !closed.get();
    }

    @Override
    public boolean isHealthy() {
        return isRunning() && lastHeartbeatOk.get();
    }

    /** Hooks for {@code VardeTester} and engine tests; not part of the stable API. */
    public EngineTestHooks testHooks() {
        return testHooks;
    }

    @Override
    public VardeHealth health() {
        return healthReporter.health();
    }

    @Override
    public String schema() {
        return schema.name();
    }

    /** The Postgres schema this engine's tables live in. */
    public SqlSchema sqlSchema() {
        return schema;
    }

    /** Pauses this node's local worker for {@code topicName} without affecting other topics or DB state. */
    public boolean pauseWorker(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Integer tid = topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        if (worker == null) {
            return false;
        }
        worker.pause();
        return true;
    }

    /** Resumes this node's locally paused worker for {@code topicName}. */
    public boolean resumeWorker(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Integer tid = topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        if (worker == null) {
            return false;
        }
        worker.resume();
        return true;
    }

    /** True when this node has a local worker for {@code topicName} that is currently paused locally. */
    public boolean isWorkerPaused(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Integer tid = topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        return worker != null && worker.isPaused();
    }

    boolean isWorkerEnabled(InternalTopic<?> reg) {
        if (!processingEnabled || !reg.hasWorker()) {
            return false;
        }
        String name = reg.name();
        boolean included = includeTopicPatterns.isEmpty() || matchesAnyPattern(name, includeTopicPatterns);
        boolean excluded = matchesAnyPattern(name, excludeTopicPatterns);
        return included && !excluded;
    }

    private static boolean matchesAnyPattern(String name, List<Pattern> patterns) {
        for (Pattern p : patterns) {
            if (p.matcher(name).matches()) {
                return true;
            }
        }
        return false;
    }

    void onListenEstablished() {
        wakeOnePerTopic();
    }

    /** Returns the names of topics registered on this node. */
    public List<String> registeredTopicNames() {
        if (started.get()) {
            return List.copyOf(registrations.keySet());
        }
        topicLifecycleLock.lock();
        try {
            return List.copyOf(pendingTopics.keySet());
        } finally {
            topicLifecycleLock.unlock();
        }
    }

    /** Returns the names of topics actively processed by local workers on this node. */
    public Set<String> processingTopicNames() {
        return Set.copyOf(enabledWorkerTopics);
    }

    /** Returns the effective {@link TopicOptions} for a registered topic, or null if not registered. */
    public @Nullable TopicOptions registeredTopicOptions(String topicName) {
        InternalTopic<?> reg = registrations.get(topicName);
        return reg != null ? reg.options() : null;
    }

    @Override
    public <T> PushResult push(TaskDraft<T> draft) {
        return pushAll(List.of(draft)).getFirst();
    }

    @Override
    public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return List.of();
        }
        drafts = pushes.interceptPush(drafts, PushInterceptor.PushContext.producer());
        String topicName = drafts.getFirst().topicName();
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction active = activeTx.get();
            Optional<Connection> boundConn = active.connection();
            if (boundConn.isPresent()) {
                Connection conn = boundConn.get();
                VardeObserver.PushScope pushScope = safeOpenPushScope(topicName);
                boolean handedOff = false;
                try {
                    PushPath.PushOutcome outcome;
                    try {
                        outcome = pushes.pushOnConnection(SchemaJdbc.wrap(conn, schema), drafts, pushScope.systemMeta());
                    } finally {
                        active.release(conn);
                    }
                    pushScope.detachScope();
                    active.afterCompletion(committed -> {
                        try {
                            if (!committed) {
                                safeScopeError(pushScope, new VardeException("Push transaction rolled back"));
                            }
                        } finally {
                            safeCloseScope(pushScope);
                        }
                    });
                    handedOff = true;
                    active.afterCommit(() -> pushes.announceCommitted(outcome));
                    return outcome.results();
                } catch (Throwable t) {
                    if (!handedOff) {
                        safeScopeError(pushScope, t);
                        safeCloseScope(pushScope);
                    }
                    throw t;
                }
            }
            // M12: Active transaction belongs to another DataSource/manager -> fail fast rather than silently splitting tx
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        VardeObserver.PushScope pushScope = safeOpenPushScope(topicName);
        try {
            PushPath.PreparedPush<T> prepared = pushes.preparePush(drafts, null, null, pushScope.systemMeta());
            boolean syncCommit = synchronousCommitFor(prepared.topicName());
            PushPath.PushOutcome outcome = pushes.isSingleStatementPush(prepared)
                // One statement is atomic on its own: skip the separate COMMIT round trip
                ? tx.inAutoCommit(dataSource, conn -> pushes.executePush(conn, prepared, syncCommit))
                : tx.inTransaction(dataSource, syncCommit, conn -> pushes.executePush(conn, prepared));
            pushes.announceCommitted(outcome);
            return outcome.results();
        } catch (Throwable t) {
            safeScopeError(pushScope, t);
            throw t;
        } finally {
            safeCloseScope(pushScope);
        }
    }

    @Override
    public int cancelPending(String topicName, String identifier) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(identifier, "identifier");
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction active = activeTx.get();
            Optional<Connection> boundConn = active.connection();
            if (boundConn.isPresent()) {
                Connection conn = boundConn.get();
                PostgresProtocol.TopicEffect effect;
                try {
                    effect = pushes.cancelPendingOnConnection(SchemaJdbc.wrap(conn, schema), topicName, identifier);
                } finally {
                    active.release(conn);
                }
                if (!effect.topicIds().isEmpty()) {
                    active.afterCommit(() -> announceTopics(effect.topicIds()));
                }
                return effect.affected();
            }
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        PostgresProtocol.TopicEffect effect = tx.inTransaction(
            dataSource, conn -> pushes.cancelPendingOnConnection(conn, topicName, identifier));
        if (!effect.topicIds().isEmpty()) {
            announceTopics(effect.topicIds());
        }
        return effect.affected();
    }

    @Override
    public Pusher on(Connection callerConnection) {
        Objects.requireNonNull(callerConnection, "connection");
        Connection connection = SchemaJdbc.wrap(callerConnection, schema);
        return new Pusher() {
            // Pushes made inside the caller's open transaction, announced by afterCommit()
            private final java.util.Queue<PushPath.PushOutcome> pending = new java.util.concurrent.ConcurrentLinkedQueue<>();
            // Wake-ups of batch operations made inside the caller's open transaction, run by afterCommit()
            private final java.util.Queue<Runnable> pendingWakeUps = new java.util.concurrent.ConcurrentLinkedQueue<>();

            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return pushAll(List.of(draft)).getFirst();
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                if (drafts.isEmpty()) {
                    return List.of();
                }
                List<TaskDraft<T>> intercepted = pushes.interceptPush(drafts, PushInterceptor.PushContext.producer());
                String topicName = intercepted.getFirst().topicName();
                VardeObserver.PushScope pushScope = safeOpenPushScope(topicName);
                try {
                    PushPath.PushOutcome outcome = pushes.pushOnConnection(connection, intercepted, pushScope.systemMeta());
                    if (PushPath.isAutoCommit(connection)) {
                        // Already committed: wake workers now, exactly like a push outside any transaction
                        pushes.announceCommitted(outcome);
                    } else {
                        pending.add(outcome);
                    }
                    return outcome.results();
                } catch (Throwable t) {
                    safeScopeError(pushScope, t);
                    throw t;
                } finally {
                    safeCloseScope(pushScope);
                }
            }

            @Override
            public int cancelPending(String topicName, String identifier) {
                Objects.requireNonNull(topicName, "topicName");
                Objects.requireNonNull(identifier, "identifier");
                PostgresProtocol.TopicEffect effect = pushes.cancelPendingOnConnection(connection, topicName, identifier);
                if (!effect.topicIds().isEmpty()) {
                    Runnable wakeUp = () -> announceTopics(effect.topicIds());
                    if (PushPath.isAutoCommit(connection)) {
                        wakeUp.run();
                    } else {
                        pendingWakeUps.add(wakeUp);
                    }
                }
                return effect.affected();
            }

            @Override
            public Batches batches() {
                return new EngineBatches(VardeEngine.this, connection, wakeUp -> {
                    if (PushPath.isAutoCommit(connection)) {
                        wakeUp.run();
                    } else {
                        pendingWakeUps.add(wakeUp);
                    }
                });
            }

            @Override
            public void afterCommit() {
                PushPath.PushOutcome outcome = pending.poll();
                while (outcome != null) {
                    pushes.announceCommitted(outcome);
                    outcome = pending.poll();
                }
                Runnable wakeUp = pendingWakeUps.poll();
                while (wakeUp != null) {
                    wakeUp.run();
                    wakeUp = pendingWakeUps.poll();
                }
            }
        };
    }

    @Override
    public VardeAdmin admin() {
        return new EngineAdmin(VardeEngine.this);
    }

    @Override
    public Batches batches() {
        return new EngineBatches(this);
    }

    /**
     * Wakes local workers and schedules a cross-node wake-up for a topic with newly ready work. Topics
     * this node has never seen are looked up in Postgres, so a node that does not consume the topic
     * (an admin or scheduler node) still reaches the nodes that do.
     */
    public void announceReady(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Integer topicId = topicIds.get(topicName);
        if (topicId == null) {
            Optional<Integer> stored = tx.inTransaction(dataSource, conn -> Optional.ofNullable(protocol.findTopicId(conn, topicName)));
            if (stored.isEmpty()) {
                return; // no such topic, so nothing can be queued on it
            }
            topicId = stored.get();
            topicIds.putIfAbsent(topicName, topicId);
        }
        announceTopic(topicId);
    }

    void announceTopic(int topicId) {
        WakeUpBus bus = wakeUpBus;
        if (bus != null) {
            bus.announceReady(topicId);
        } else {
            wakeTopic(topicId);
        }
    }

    /** Like {@link #announceTopic(int)}, also waking workers a claim gate deferred, on every node. */
    void announceGateWake(int topicId) {
        WakeUpBus bus = wakeUpBus;
        if (bus != null) {
            bus.announceGateWake(topicId);
        } else {
            wakeTopicForGate(topicId);
        }
    }

    void announceTopics(Collection<Integer> topicIdsToWake) {
        for (int topicId : topicIdsToWake) {
            announceTopic(topicId);
        }
    }

    /**
     * Wakes the housekeeper for newly scheduled tasks, unless it already plans a pass by the time the first of
     * them is due. Wakes it unconditionally when {@code due} is null (unknown).
     */
    void wakeHousekeeperFor(Housekeeper.@Nullable NextDue due) {
        if (due == null || !housekeeper.isCoveredByPlan(due)) {
            wakeHousekeeper();
        }
    }

    /** Wakes the event-driven housekeeper immediately (useful in tests after advancing clock). */
    public void wakeHousekeeper() {
        housekeepEpoch.incrementAndGet();
        housekeepLock.lock();
        try {
            housekeepWake.signalAll();
        } finally {
            housekeepLock.unlock();
        }
    }

    /** Executes one immediate promote/expire/auto-revive pass synchronously (useful in tests). */
    public int runHousekeepingOnce() {
        housekeepExecLock.lock();
        try {
            PostgresProtocol.HousekeepResult res = tx.inAutoCommit(dataSource, conn -> protocol.promoteAndExpire(conn, 500));
            announceTopics(res.topicIds());
            int autoRevived = housekeeper.autoReviveDeadLettersOnce();
            return res.promoted() + res.expiredTtl() + res.requeued() + autoRevived;
        } finally {
            housekeepExecLock.unlock();
        }
    }

    /** Rebuilds bloated or invalid {@code run_queue} indexes now; returns the rebuilt index names. */
    public List<String> reindexOnce() {
        return housekeeper.reindexOnce();
    }

    public List<IndexMaintenance.IndexStat> indexStats() {
        return housekeeper.indexStats();
    }

    List<RetentionPurgeCallback> purgeCallbacksFor(String topic) {
        if (globalPurgeCallbacks.isEmpty() && topicPurgeCallbacks.isEmpty()) {
            return List.of();
        }
        List<RetentionPurgeCallback> scoped = topicPurgeCallbacks.get(topic);
        if (scoped == null || scoped.isEmpty()) {
            return globalPurgeCallbacks;
        }
        if (globalPurgeCallbacks.isEmpty()) {
            return scoped;
        }
        List<RetentionPurgeCallback> combined = new ArrayList<>(globalPurgeCallbacks.size() + scoped.size());
        combined.addAll(globalPurgeCallbacks);
        combined.addAll(scoped);
        return combined;
    }

    /** Deletes outcomes older than their topic and outcome retention. Returns the number deleted. */
    public int purgeExpiredOutcomesOnce() {
        return housekeeper.purgeExpiredOutcomesOnce();
    }

    /** Deletes dead letters older than their topic's dead-letter retention. Returns the number deleted. */
    public int purgeExpiredDeadLettersOnce() {
        return housekeeper.purgeExpiredDeadLettersOnce();
    }

    /** Automatically revives due dead letters across unpaused topics with an auto-revive policy. */
    public int autoReviveDeadLettersOnce() {
        return housekeeper.autoReviveDeadLettersOnce();
    }

    public int pruneStoppedNodesOnce() {
        return housekeeper.pruneStoppedNodesOnce();
    }

    public int pruneAttemptErrorsOnce() {
        return housekeeper.pruneAttemptErrorsOnce();
    }

    /** Deletes ended {@code dedupKey(key, window)} windows. Returns the number deleted. */
    public int pruneDedupWindowsOnce() {
        return housekeeper.pruneDedupWindowsOnce();
    }

    /** Completes sealed batches with nothing pending that were left uncompleted. Returns the batches completed. */
    public int completeReadyBatchesOnce() {
        return housekeeper.completeReadyBatchesOnce();
    }

    /** Deletes batches that finished longer than the batch retention ago. Returns the rows deleted. */
    public int pruneFinishedBatchesOnce() {
        return housekeeper.pruneFinishedBatchesOnce();
    }

    /** Current simulated DB clock offset (zero unless a test clock is attached). */
    public Duration clockOffset() {
        return currentClockOffset();
    }

    /** Returns the registered node id, or -1 if not started. */
    public long nodeId() {
        return nodeId.get();
    }

    /** True while this node's LISTEN connection is up (idle workers then poll every {@code listeningPollInterval}). */
    public boolean isListening() {
        WakeUpBus bus = this.wakeUpBus;
        return bus != null && bus.isListening();
    }

    /** True when the LISTEN wake-up connection bypasses the connection pool. */
    public boolean usesDirectListenConnection() {
        WakeUpBus bus = this.wakeUpBus;
        return bus != null && bus.usesDirectListenConnection();
    }

    /** Test hook: true if the given topic is currently held back from claiming in memory. */
    public boolean isTopicHeld(String topicName) {
        Predicate<String> hold = testHoldTopic.get();
        return hold != null && hold.test(topicName);
    }

    boolean isHeldForClaim(String topicName) {
        if (!isTopicHeld(topicName)) {
            return false;
        }
        AtomicInteger permits = testStepPermits.get(topicName);
        if (permits == null) {
            return true;
        }
        while (true) {
            int left = permits.get();
            if (left <= 0) {
                return true;
            }
            if (permits.compareAndSet(left, left - 1)) {
                return false;
            }
        }
    }

    /** Test hook: the injected failure for the next task of {@code topicName}, or null to run the handler. */
    @Nullable Throwable injectedFailure(String topicName) {
        Function<String, @Nullable Throwable> injector = testFailureInjector.get();
        return injector == null ? null : injector.apply(topicName);
    }

    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    static boolean isNoop(VardeObserver observer) {
        return observer == VardeObserver.NOOP;
    }

    /** Listener notified after a push transaction commits (used by {@code VardeTester}). */
    @FunctionalInterface
    public interface PushCaptureListener {
        void onCommittedPush(String topicName, List<? extends TaskDraft<?>> drafts, List<PushResult> results);
    }

    /** Earliest scheduled task timestamp alongside current DB time (used by {@code VardeTester.drain}). */
    public record NextScheduledRun(Instant nextRunAt, Instant dbNow) {}

    void emit(TaskEvent event) {
        safeObserve(() -> observer.onEvent(event));
    }

    void wakeTopic(int topicId) {
        TopicWorker<?> worker = workersByTopicId.get(topicId);
        if (worker != null) {
            worker.wake();
        }
    }

    void wakeTopicForGate(String topicName) {
        Integer tid = topicIds.get(topicName);
        if (tid != null) {
            wakeTopicForGate(tid);
        }
    }

    void wakeTopicForGate(int topicId) {
        TopicWorker<?> worker = workersByTopicId.get(topicId);
        if (worker != null) {
            worker.wakeForGate();
        }
    }

    /** Wakes one idle slot per topic (used on LISTEN reconnect to avoid a full-concurrency stampede). */
    void wakeOnePerTopic() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wake();
        }
    }

    /** Wakes every slot on every topic (shutdown/drain, fencing, hold toggles, and explicit test hooks). */
    void wakeAllTopics() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wakeAll();
        }
    }

    void wakeAllTopicsForGate() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wakeForGate();
        }
    }

    Map<String, String> safeCaptureSystemMeta(String topic) {
        try {
            return observer.captureSystemMeta(topic);
        } catch (RuntimeException e) {
            log.debug("Observer captureSystemMeta failed for topic {}: {}", topic, e.getMessage());
            return Map.of();
        }
    }

    VardeObserver.PushScope safeOpenPushScope(String topic) {
        if (isNoop(observer)) {
            return VardeObserver.PushScope.NOOP;
        }
        try {
            return observer.openPushScope(topic);
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer openPushScope failed for topic {}: {}", topic, t.getMessage());
            return VardeObserver.PushScope.NOOP;
        }
    }

    void safeScopeError(VardeObserver.Scope scope, Throwable error) {
        try {
            scope.onError(error);
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer scope.onError failed: {}", t.getMessage());
        }
    }

    void safeCloseScope(VardeObserver.Scope scope) {
        try {
            scope.close();
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer scope.close failed: {}", t.getMessage());
        }
    }

    void safeObserve(Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer callback failed: {}", t.getMessage());
        }
    }

    VardeObserver.Scope safeOpenScope(ActiveTaskHandle<?> handle) {
        try {
            return observer.openExecutionScope(handle, handle.systemMeta());
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer openExecutionScope failed: {}", t.getMessage());
            return VardeObserver.Scope.NOOP;
        }
    }

    VardeObserver.Scope safeOpenStepScope(String topic, String stepName) {
        try {
            return observer.openStepScope(topic, stepName);
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer openStepScope failed: {}", t.getMessage());
            return VardeObserver.Scope.NOOP;
        }
    }

    VardeObserver.Scope safeOpenBatchScope(String topic, List<? extends ActiveTaskHandle<?>> handles) {
        if (handles.size() == 1) {
            return handles.getFirst().openScope();
        }
        if (!eventsEnabled) {
            return VardeObserver.Scope.NOOP;
        }
        try {
            List<Map<String, String>> metas = new ArrayList<>(handles.size());
            for (ActiveTaskHandle<?> h : handles) {
                metas.add(h.systemMeta());
            }
            return observer.openBatchExecutionScope(topic, List.copyOf(handles), Collections.unmodifiableList(metas));
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer openBatchExecutionScope failed: {}", t.getMessage());
            return VardeObserver.Scope.NOOP;
        }
    }
}
