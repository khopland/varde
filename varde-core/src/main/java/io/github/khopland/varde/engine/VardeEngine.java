package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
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

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeAdminObserver;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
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
    final boolean managePartitions;
    final DataSource maintenanceDataSource;
    final Duration reindexInterval;
    final double reindexBloatThreshold;
    final boolean listenNotifications;
    final boolean processingEnabled;
    final List<Pattern> includeTopicPatterns;
    final List<Pattern> excludeTopicPatterns;
    final UnaryOperator<TopicRegistration<?>> batchContextBinder;
    final Set<String> enabledWorkerTopics = ConcurrentHashMap.newKeySet();
    final Map<String, TopicOptions> activeWorkerTopicOptions = new ConcurrentHashMap<>();
    final Duration heartbeatInterval;
    final Duration nodeLease;
    final Duration nodeRetention;
    final Duration shutdownDrainTimeout;
    final int maxDbInFlight;
    final int maxPayloadBytes;
    final Semaphore dbInFlight;
    final TransactionBinding transactionBinding;
    final Supplier<Duration> clockOffsetSupplier;
    final VardeObserver observer;
    /** False when no observer is configured, so the hot path builds no {@link TaskEvent}s. */
    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    final boolean eventsEnabled;
    final VardeAdminObserver adminObserver;
    final boolean adminAuditEnabled;
    final Supplier<@Nullable String> adminActorResolver;
    final List<TopicExtension> extensions;
    /** Push interceptors per topic name, resolved on the first push to that topic. */
    final Map<String, List<PushInterceptor>> pushInterceptorsByTopic = new ConcurrentHashMap<>();
    final List<TopicExtension> startedExtensions = new CopyOnWriteArrayList<>();
    final PayloadCodecs codecs;
    final PostgresProtocol protocol;
    final EngineTestHooks testHooks;
    final EngineHealth healthReporter;
    final EngineLifecycle lifecycle;
    final Housekeeper housekeeper;
    final PushPath pushes;
    final EngineTx tx;
    final BatchStore batchStore;
    final Map<String, TopicRegistration<?>> registrations = new ConcurrentHashMap<>();
    final ReentrantLock topicLifecycleLock = new ReentrantLock();
    final List<Consumer<TopicFamilySync.Notification>> familyListeners = new CopyOnWriteArrayList<>();
    final List<Runnable> familyReconnectListeners = new CopyOnWriteArrayList<>();
    final List<Runnable> familyStartListeners = new CopyOnWriteArrayList<>();

    final Map<String, Short> topicIds = new ConcurrentHashMap<>();
    final Map<Short, TopicWorker<?>> workersByTopicId = new ConcurrentHashMap<>();
    final Map<Long, ActiveTaskHandle<?>> activeTasks = new ConcurrentHashMap<>();
    /** M-10: Tracks every task claimed by this node from claim/prefetch return until AFTER DB commit returns. */
    final Set<Long> claimedInFlight = ConcurrentHashMap.newKeySet();
    final Map<Long, PostgresProtocol.ProgressUpdate> pendingProgress = new ConcurrentHashMap<>();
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

    public VardeEngine(
        DataSource dataSource,
        DataSource heartbeatDataSource,
        String nodeName,
        boolean migrateSchema,
        boolean managePartitions,
        DataSource maintenanceDataSource,
        Duration reindexInterval,
        double reindexBloatThreshold,
        boolean listenNotifications,
        boolean processingEnabled,
        List<Pattern> includeTopicPatterns,
        List<Pattern> excludeTopicPatterns,
        UnaryOperator<TopicRegistration<?>> batchContextBinder,
        Duration heartbeatInterval,
        Duration nodeLease,
        Duration nodeRetention,
        Duration shutdownDrainTimeout,
        int maxDbInFlight,
        int maxPayloadBytes,
        TransactionBinding transactionBinding,
        Supplier<Duration> clockOffsetSupplier,
        VardeObserver observer,
        VardeAdminObserver adminObserver,
        Supplier<@Nullable String> adminActorResolver,
        List<TopicExtension> extensions,
        PayloadCodecs codecs,
        List<TopicRegistration<?>> initialRegistrations,
        SqlSchema schema
    ) {
        this.schema = schema;
        this.testHooks = new EngineTestHooks(this);
        this.healthReporter = new EngineHealth(this);
        this.lifecycle = new EngineLifecycle(this);
        this.housekeeper = new Housekeeper(this);
        this.pushes = new PushPath(this);
        this.tx = new EngineTx(this);
        this.rawDataSource = dataSource;
        this.dataSource = SchemaJdbc.wrap(dataSource, schema);
        this.heartbeatDataSource = SchemaJdbc.wrap(heartbeatDataSource, schema);
        this.nodeName = nodeName;
        this.migrateSchema = migrateSchema;
        this.managePartitions = managePartitions;
        this.maintenanceDataSource = SchemaJdbc.wrap(maintenanceDataSource, schema);
        this.reindexInterval = reindexInterval;
        this.reindexBloatThreshold = reindexBloatThreshold;
        this.listenNotifications = listenNotifications;
        this.processingEnabled = processingEnabled;
        this.includeTopicPatterns = includeTopicPatterns;
        this.excludeTopicPatterns = excludeTopicPatterns;
        this.batchContextBinder = batchContextBinder;
        this.heartbeatInterval = heartbeatInterval;
        this.nodeLease = nodeLease;
        this.nodeRetention = nodeRetention;
        this.shutdownDrainTimeout = shutdownDrainTimeout;
        this.maxDbInFlight = maxDbInFlight;
        this.maxPayloadBytes = maxPayloadBytes;
        this.dbInFlight = new Semaphore(maxDbInFlight);
        this.transactionBinding = transactionBinding;
        this.clockOffsetSupplier = clockOffsetSupplier;
        this.observer = observer;
        this.eventsEnabled = !isNoop(observer);
        this.adminObserver = adminObserver;
        this.adminAuditEnabled = !isNoop(adminObserver);
        this.adminActorResolver = adminActorResolver;
        this.extensions = extensions;
        this.codecs = codecs;
        this.protocol = new PostgresProtocol(clockOffsetSupplier);
        this.batchStore = new BatchStore(new DbClock(clockOffsetSupplier));
        for (TopicRegistration<?> reg : initialRegistrations) {
            lifecycle.registerInMemory(reg);
        }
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

    @Override
    public <T> void mountTopic(TopicRegistration<T> registration) {
        lifecycle.mountTopic(registration);
    }

    @Override
    public boolean unmountTopic(String topicName) {
        return lifecycle.unmountTopic(topicName, shutdownDrainTimeout);
    }

    @Override
    public boolean unmountTopic(String topicName, Duration drainTimeout) {
        return lifecycle.unmountTopic(topicName, drainTimeout);
    }

    /** Pauses this node's local worker for {@code topicName} without affecting other topics or DB state. */
    public boolean pauseWorker(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Short tid = topicIds.get(topicName);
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
        Short tid = topicIds.get(topicName);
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
        Short tid = topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        return worker != null && worker.isPaused();
    }

    /** Registers a listener invoked when a peer node broadcasts a topic family key change via {@code NOTIFY}. */
    public void addFamilyListener(Consumer<TopicFamilySync.Notification> listener) {
        familyListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Removes a previously registered topic family notification listener. */
    public void removeFamilyListener(Consumer<TopicFamilySync.Notification> listener) {
        familyListeners.remove(listener);
    }

    /** Registers a callback invoked when the {@code LISTEN} connection is established or re-established. */
    public void addFamilyReconnectListener(Runnable listener) {
        familyReconnectListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Removes a previously registered {@code LISTEN} reconnect callback. */
    public void removeFamilyReconnectListener(Runnable listener) {
        familyReconnectListeners.remove(listener);
    }

    /** Registers a callback invoked once the engine finishes starting up. */
    public void addFamilyStartListener(Runnable listener) {
        familyStartListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Removes a previously registered engine-start callback. */
    public void removeFamilyStartListener(Runnable listener) {
        familyStartListeners.remove(listener);
    }

    /** Seeds initial static keys in {@code varde.topic_family_key} without overriding existing rows. */
    public void seedFamilyKeys(String familyName, Collection<String> keyValues) {
        Objects.requireNonNull(familyName, "familyName");
        Objects.requireNonNull(keyValues, "keyValues");
        if (keyValues.isEmpty()) {
            return;
        }
        tx.inTransaction(dataSource, conn -> {
            for (String keyValue : keyValues) {
                TopicFamilySync.seedActive(conn, familyName, keyValue);
            }
            return Boolean.TRUE;
        });
    }

    /** Persists {@code (familyName, keyValue)} as active in {@code varde.topic_family_key}. */
    public boolean activateFamilyKey(String familyName, String keyValue) {
        return tx.inTransaction(dataSource, conn -> TopicFamilySync.activate(conn, familyName, keyValue));
    }

    /** Marks {@code (familyName, keyValue)} as inactive in {@code varde.topic_family_key}. */
    public boolean deactivateFamilyKey(String familyName, String keyValue) {
        return tx.inTransaction(dataSource, conn -> TopicFamilySync.deactivate(conn, familyName, keyValue));
    }

    /** Returns all currently active keys for {@code familyName} from {@code varde.topic_family_key}. */
    public Set<String> listActiveFamilyKeys(String familyName) {
        return tx.inTransaction(dataSource, conn -> TopicFamilySync.listActiveKeys(conn, familyName));
    }

    /** Broadcasts a topic family key change notification to peer nodes via {@link SqlSchema#familyNotifyChannel()}. */
    public void notifyFamilyChange(TopicFamilySync.Action action, String familyName, String keyValue) {
        Objects.requireNonNull(action, "action");
        tx.inAutoCommit(dataSource, conn -> {
            TopicFamilySync.sendNotify(conn, schema.familyNotifyChannel(), nodeId.get(), action, familyName, keyValue);
            return Boolean.TRUE;
        });
    }

    /**
     * Dispatches a topic family key change to local family listeners and broadcasts it to peer nodes.
     * Used by administrative surfaces (such as {@code varde-ui}) that mutate {@code varde.topic_family_key}
     * directly rather than through a typed {@code TopicFamily} handle.
     */
    public void dispatchFamilyChange(TopicFamilySync.Action action, String familyName, String keyValue) {
        TopicFamilySync.Notification note = new TopicFamilySync.Notification(0L, action, familyName, keyValue);
        for (Consumer<TopicFamilySync.Notification> listener : familyListeners) {
            try {
                listener.accept(note);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                log.warn("Topic family listener failed for {}:{}: {}", note.familyName(), note.keyValue(), t.getMessage());
            }
        }
        if (isLifecycleActive()) {
            notifyFamilyChange(action, familyName, keyValue);
        }
    }

    boolean isWorkerEnabled(TopicRegistration<?> reg) {
        if (!processingEnabled || !reg.hasWorker()) {
            return false;
        }
        String name = reg.ref().name();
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

    void handleFamilyNotification(String payload) {
        TopicFamilySync.Notification note = TopicFamilySync.decode(payload);
        if (note == null || note.originNodeId() == nodeId.get()) {
            return;
        }
        for (Consumer<TopicFamilySync.Notification> listener : familyListeners) {
            try {
                listener.accept(note);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                log.warn("Topic family listener failed for {}:{}: {}", note.familyName(), note.keyValue(), t.getMessage());
            }
        }
    }

    void onEngineStarted() {
        for (Runnable listener : familyStartListeners) {
            try {
                listener.run();
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                log.warn("Topic family start listener failed: {}", t.getMessage());
            }
        }
    }

    void onListenEstablished() {
        wakeOnePerTopic();
        for (Runnable listener : familyReconnectListeners) {
            try {
                listener.run();
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                log.warn("Topic family reconnect listener failed: {}", t.getMessage());
            }
        }
    }

    /** Returns the names of topics registered on this node. */
    public List<String> registeredTopicNames() {
        return List.copyOf(registrations.keySet());
    }

    /** Returns the names of topics actively processed by local workers on this node. */
    public Set<String> processingTopicNames() {
        return Set.copyOf(enabledWorkerTopics);
    }

    /** Returns the effective {@link TopicOptions} for a registered topic, or null if not registered. */
    public @Nullable TopicOptions registeredTopicOptions(String topicName) {
        TopicRegistration<?> reg = registrations.get(topicName);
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
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction tx = activeTx.get();
            Optional<Connection> boundConn = tx.connection();
            if (boundConn.isPresent()) {
                // H7: Do not cache newly created topic IDs while inside a caller tx that may roll back
                PushPath.PushOutcome outcome = pushes.pushOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), drafts, false);
                tx.afterCommit(() -> pushes.announceCommitted(outcome));
                return outcome.results();
            }
            // M12: Active transaction belongs to another DataSource/manager -> fail fast rather than silently splitting tx
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        PushPath.PreparedPush<T> prepared = pushes.preparePush(drafts, null, null, null);
        PushPath.PushOutcome outcome = pushes.isSingleStatementPush(prepared)
            // One statement is atomic on its own: skip the separate COMMIT round trip
            ? tx.inAutoCommit(dataSource, conn -> pushes.executePush(conn, prepared, true))
            : tx.inTransaction(dataSource, conn -> pushes.executePush(conn, prepared, true));
        pushes.notifyAfterPush(outcome);
        return outcome.results();
    }

    @Override
    public BatchResult pushBatch(BatchDraft batch) {
        Objects.requireNonNull(batch, "batch");
        BatchDraft intercepted = pushes.interceptBatch(batch, PushInterceptor.PushContext.producer());
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction tx = activeTx.get();
            Optional<Connection> boundConn = tx.connection();
            if (boundConn.isPresent()) {
                List<PushPath.PushOutcome> outcomes = new ArrayList<>();
                BatchResult result = pushes.pushBatchOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), intercepted, null, null, null, outcomes);
                tx.afterCommit(() -> outcomes.forEach(pushes::announceCommitted));
                return result;
            }
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        List<PushPath.PushOutcome> outcomes = new ArrayList<>();
        BatchResult result = tx.inTransaction(dataSource, conn -> {
            outcomes.clear();
            return pushes.pushBatchOnConnection(conn, intercepted, null, null, null, outcomes);
        });
        outcomes.forEach(pushes::announceCommitted);
        return result;
    }

    @Override
    public int cancelPending(TopicRef<?> topic, String identifier) {
        Objects.requireNonNull(topic, "topic");
        Objects.requireNonNull(identifier, "identifier");
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            Optional<Connection> boundConn = activeTx.get().connection();
            if (boundConn.isPresent()) {
                return pushes.cancelPendingOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), topic.name(), identifier);
            }
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        return tx.inTransaction(dataSource, conn -> pushes.cancelPendingOnConnection(conn, topic.name(), identifier));
    }

    @Override
    public Pusher on(Connection callerConnection) {
        Objects.requireNonNull(callerConnection, "connection");
        Connection connection = SchemaJdbc.wrap(callerConnection, schema);
        return new Pusher() {
            // Pushes made inside the caller's open transaction, announced by afterCommit()
            private final java.util.Queue<PushPath.PushOutcome> pending = new java.util.concurrent.ConcurrentLinkedQueue<>();

            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return pushAll(List.of(draft)).getFirst();
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                if (drafts.isEmpty()) {
                    return List.of();
                }
                PushPath.PushOutcome outcome = pushes.pushOnConnection(
                    connection, pushes.interceptPush(drafts, PushInterceptor.PushContext.producer()), false);
                if (PushPath.isAutoCommit(connection)) {
                    // Already committed: wake workers now, exactly like a push outside any transaction
                    pushes.announceCommitted(outcome);
                } else {
                    pending.add(outcome);
                }
                return outcome.results();
            }

            @Override
            public BatchResult pushBatch(BatchDraft batch) {
                Objects.requireNonNull(batch, "batch");
                BatchDraft intercepted = pushes.interceptBatch(batch, PushInterceptor.PushContext.producer());
                List<PushPath.PushOutcome> outcomes = new ArrayList<>();
                if (!PushPath.isAutoCommit(connection)) {
                    BatchResult result = pushes.pushBatchOnConnection(connection, intercepted, null, null, null, outcomes);
                    pending.addAll(outcomes);
                    return result;
                }
                // Children must not become claimable before they are linked to the batch: one transaction
                BatchResult result;
                try {
                    connection.setAutoCommit(false);
                    try {
                        result = pushes.pushBatchOnConnection(connection, intercepted, null, null, null, outcomes);
                        connection.commit();
                    } catch (Throwable t) {
                        try {
                            connection.rollback();
                        } catch (SQLException rb) {
                            t.addSuppressed(rb);
                        }
                        throw t;
                    } finally {
                        try {
                            connection.setAutoCommit(true);
                        } catch (SQLException ignored) {
                            // Connection may be broken after rollback; do not mask original failure
                        }
                    }
                } catch (SQLException e) {
                    throw new VardeException("Failed to push batch", e);
                }
                outcomes.forEach(VardeEngine.this.pushes::announceCommitted);
                return result;
            }

            @Override
            public int cancelPending(TopicRef<?> topic, String identifier) {
                Objects.requireNonNull(topic, "topic");
                Objects.requireNonNull(identifier, "identifier");
                return pushes.cancelPendingOnConnection(connection, topic.name(), identifier);
            }

            @Override
            public void afterCommit() {
                PushPath.PushOutcome outcome = pending.poll();
                while (outcome != null) {
                    pushes.announceCommitted(outcome);
                    outcome = pending.poll();
                }
            }
        };
    }

    @Override
    public VardeAdmin admin() {
        return new EngineAdmin(VardeEngine.this);
    }

    /**
     * Wakes local workers and schedules a cross-node wake-up for a topic with newly ready work. Topics
     * this node has never seen are looked up in Postgres, so a node that does not consume the topic
     * (an admin or scheduler node) still reaches the nodes that do.
     */
    public void announceReady(String topicName) {
        Objects.requireNonNull(topicName, "topicName");
        Short topicId = topicIds.get(topicName);
        if (topicId == null) {
            Optional<Short> stored = tx.inTransaction(dataSource, conn -> Optional.ofNullable(protocol.findTopicId(conn, topicName)));
            if (stored.isEmpty()) {
                return; // no such topic, so nothing can be queued on it
            }
            topicId = stored.get();
            topicIds.putIfAbsent(topicName, topicId);
        }
        announceTopic(topicId);
    }

    void announceTopic(short topicId) {
        WakeUpBus bus = wakeUpBus;
        if (bus != null) {
            bus.announceReady(topicId);
        } else {
            wakeTopic(topicId);
        }
    }

    void announceTopics(Collection<Short> topicIdsToWake) {
        for (short topicId : topicIdsToWake) {
            announceTopic(topicId);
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

    /** Executes one immediate promote/expire pass synchronously (useful in tests). */
    public int runHousekeepingOnce() {
        housekeepExecLock.lock();
        try {
            PostgresProtocol.HousekeepResult res = tx.inAutoCommit(dataSource, conn -> protocol.promoteAndExpire(conn, 500));
            announceTopics(res.topicIds());
            return res.promoted() + res.expiredTtl() + res.requeued();
        } finally {
            housekeepExecLock.unlock();
        }
    }

    /** Runs partition maintenance once (test and ops hook); returns partitions created or dropped. */
    public int maintainPartitionsOnce() {
        return housekeeper.maintainPartitionsOnce();
    }

    /** Rebuilds bloated or invalid {@code run_queue} indexes now; returns the rebuilt index names. */
    public List<String> reindexOnce() {
        return housekeeper.reindexOnce();
    }

    public List<IndexMaintenance.IndexStat> indexStats() {
        return housekeeper.indexStats();
    }

    public int purgeShortRetentionOnce() {
        return housekeeper.purgeShortRetentionOnce();
    }

    /** Deletes dead letters older than their topic's dead-letter retention. Returns the number deleted. */
    public int purgeExpiredDeadLettersOnce() {
        return housekeeper.purgeExpiredDeadLettersOnce();
    }

    public int pruneStoppedNodesOnce() {
        return housekeeper.pruneStoppedNodesOnce();
    }

    public int pruneAttemptErrorsOnce() {
        return housekeeper.pruneAttemptErrorsOnce();
    }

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

    /**
     * Worker-side hold check: a held topic may still claim once per step permit granted by
     * {@link EngineTestHooks#grantStepPermit}. Everything else (prefetching, the tester's idle checks)
     * keeps seeing the topic as held, so a step runs exactly one claimed batch.
     */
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

    static final BatchDraft.Result[] BATCH_SLOTS = {
        BatchDraft.Result.COMPLETED, BatchDraft.Result.EXHAUSTED, BatchDraft.Result.DISCARDED, BatchDraft.Result.CANCELLED
    };

    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    static boolean isNoop(VardeObserver observer) {
        return observer == VardeObserver.NOOP;
    }

    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    static boolean isNoop(VardeAdminObserver observer) {
        return observer == VardeAdminObserver.NOOP;
    }

    /** Listener notified after a push transaction commits (used by {@code VardeTester}). */
    @FunctionalInterface
    public interface PushCaptureListener {
        void onCommittedPush(TopicRef<?> topic, List<? extends TaskDraft<?>> drafts, List<PushResult> results);
    }

    /** Earliest scheduled task timestamp alongside current DB time (used by {@code VardeTester.drain}). */
    public record NextScheduledRun(Instant nextRunAt, Instant dbNow) {}

    void emit(TaskEvent event) {
        safeObserve(() -> observer.onEvent(event));
    }

    void emitAdmin(VardeAdminObserver.Event event) {
        try {
            adminObserver.onAdminAction(event);
        } catch (Throwable t) {
            if (EngineSupport.isFatalError(t)) {
                throw (Error) t;
            }
            log.warn("Admin observer callback failed: {}", t.getMessage());
        }
    }

    void wakeTopic(short topicId) {
        TopicWorker<?> worker = workersByTopicId.get(topicId);
        if (worker != null) {
            worker.wake();
        }
    }

    void wakeTopicForGate(String topicName) {
        Short tid = topicIds.get(topicName);
        if (tid != null) {
            TopicWorker<?> worker = workersByTopicId.get(tid);
            if (worker != null) {
                worker.wakeForGate();
            }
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
