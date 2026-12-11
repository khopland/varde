package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.BatchResult;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicRef;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeHealth;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.PushInterceptor;
import io.github.khopland.varde.extension.TaskInterceptor;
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

    private static final Logger log = LoggerFactory.getLogger(VardeEngine.class);
    private static final Duration MAX_SAFE_DELAY = Duration.ofDays(3650);
    private static final Duration MAX_GATE_SLEEP = Duration.ofDays(1);
    private static final int PURGE_BATCH = 5000;
    /**
     * Largest number of drafts sent to Postgres in one statement. Bigger {@code pushAll} calls are
     * split into chunks of this size on the same connection and transaction, so a 50,000-draft push
     * never builds giant bind arrays or one huge statement.
     */
    private static final int PUSH_CHUNK_SIZE = 1000;

    private final DataSource dataSource;
    /** The caller's DataSource, unwrapped: for pool introspection and the LISTEN connection. */
    private final DataSource rawDataSource;
    private final SqlSchema schema;
    private final DataSource heartbeatDataSource;
    private final String nodeName;
    private final boolean migrateSchema;
    private final boolean managePartitions;
    private final DataSource maintenanceDataSource;
    private final Duration reindexInterval;
    private final double reindexBloatThreshold;
    private final boolean listenNotifications;
    private final boolean processingEnabled;
    private final Set<String> enabledWorkerTopics;
    private final Duration heartbeatInterval;
    private final Duration nodeLease;
    private final Duration nodeRetention;
    private final Duration shutdownDrainTimeout;
    private final int maxDbInFlight;
    private final int maxPayloadBytes;
    private final Semaphore dbInFlight;
    private final TransactionBinding transactionBinding;
    private final Supplier<Duration> clockOffsetSupplier;
    private final VardeObserver observer;
    /** False when no observer is configured, so the hot path builds no {@link TaskEvent}s. */
    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    private final boolean eventsEnabled;
    private final List<TopicExtension> extensions;
    /** Push interceptors per topic name, resolved on the first push to that topic. */
    private final Map<String, List<PushInterceptor>> pushInterceptorsByTopic = new ConcurrentHashMap<>();
    private final List<TopicExtension> startedExtensions = new CopyOnWriteArrayList<>();
    private final PayloadCodecs codecs;
    private final PostgresProtocol protocol;
    private final BatchStore batchStore;
    private final List<TopicRegistration<?>> registrations;

    private final Map<String, Short> topicIds = new ConcurrentHashMap<>();
    private final Map<Short, TopicWorker<?>> workersByTopicId = new ConcurrentHashMap<>();
    private final Map<Long, ActiveTaskHandle<?>> activeTasks = new ConcurrentHashMap<>();
    /** M-10: Tracks every task claimed by this node from claim/prefetch return until AFTER DB commit returns. */
    private final Set<Long> claimedInFlight = ConcurrentHashMap.newKeySet();
    private final Map<Long, PostgresProtocol.ProgressUpdate> pendingProgress = new ConcurrentHashMap<>();
    private final Map<Long, Integer> orphanCandidates = new ConcurrentHashMap<>();

    private final AtomicBoolean started = new AtomicBoolean();
    /** Stops claiming new tasks while still allowing in-flight handlers to finish & commit (H3). */
    private final AtomicBoolean draining = new AtomicBoolean();
    /** Set only after in-flight handlers have drained (or timed out) to tear down heartbeats & pools. */
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean fenced = new AtomicBoolean();
    private final AtomicBoolean lastHeartbeatOk = new AtomicBoolean();
    private final AtomicReference<@Nullable Instant> lastHeartbeatAt = new AtomicReference<>();
    private final AtomicLong lastHeartbeatSuccessNanos = new AtomicLong();
    private final AtomicLong nodeId = new AtomicLong(-1);

    private final ReentrantLock heartbeatLock = new ReentrantLock(true);
    private final ReentrantLock housekeepExecLock = new ReentrantLock(true);
    private final ReentrantLock housekeepLock = new ReentrantLock();
    private final Condition housekeepWake = housekeepLock.newCondition();
    private final AtomicLong housekeepEpoch = new AtomicLong();

    // Test hooks used by varde-junit's VardeTester (zero cost in production when unset)
    private final AtomicReference<@Nullable Predicate<String>> testHoldTopic = new AtomicReference<>();
    private final AtomicReference<@Nullable BiPredicate<String, List<Long>>> testLoseCommit = new AtomicReference<>();
    private final List<PushCaptureListener> pushCaptureListeners = new CopyOnWriteArrayList<>();

    // H4: Dedicated single-thread platform executors — heartbeat is never shared with maintenance or NOTIFY
    private @Nullable ScheduledExecutorService heartbeatScheduler;
    private @Nullable ScheduledExecutorService maintenanceScheduler;
    private @Nullable ScheduledExecutorService notifyScheduler;
    private @Nullable ScheduledExecutorService deadlineScheduler;
    private @Nullable ExecutorService workerExecutor;
    private @Nullable WakeUpBus wakeUpBus;
    private @Nullable Thread housekeeperThread;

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
        Set<String> enabledWorkerTopics,
        Duration heartbeatInterval,
        Duration nodeLease,
        Duration nodeRetention,
        Duration shutdownDrainTimeout,
        int maxDbInFlight,
        int maxPayloadBytes,
        TransactionBinding transactionBinding,
        Supplier<Duration> clockOffsetSupplier,
        VardeObserver observer,
        List<TopicExtension> extensions,
        PayloadCodecs codecs,
        List<TopicRegistration<?>> registrations,
        SqlSchema schema
    ) {
        this.schema = schema;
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
        this.enabledWorkerTopics = enabledWorkerTopics;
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
        this.extensions = extensions;
        this.codecs = codecs;
        this.protocol = new PostgresProtocol(clockOffsetSupplier);
        this.batchStore = new BatchStore(new DbClock(clockOffsetSupplier));
        this.registrations = registrations;
    }

    @Override
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        draining.set(false);
        closed.set(false);
        fenced.set(false);

        try {
            OptionalInt poolMax = PoolInfo.maximumSize(rawDataSource);
            if (poolMax.isPresent() && maxDbInFlight > poolMax.getAsInt()) {
                log.warn("maxDbInFlight ({}) exceeds DataSource maximumPoolSize ({}); workers may queue on the connection pool",
                    maxDbInFlight, poolMax.getAsInt());
            }

            if (migrateSchema) {
                SchemaMigrator.migrate(rawDataSource, schema);
            }

            // M-9: Anchor local lease watchdog BEFORE the registration transaction starts
            long regStartNanos = System.nanoTime();
            long id = inTransaction(dataSource, conn -> {
                if (managePartitions) {
                    protocol.ensurePartitions(conn);
                }
                for (TopicRegistration<?> reg : registrations) {
                    TopicOptions opts = reg.options();
                    short tid = opts != null
                        ? protocol.ensureTopic(conn, reg.ref().name(), opts)
                        : protocol.getOrCreateTopic(conn, reg.ref().name());
                    topicIds.put(reg.ref().name(), tid);
                }
                return processingEnabled ? protocol.registerNode(conn, nodeName, nodeLease) : 0L;
            });
            nodeId.set(id);
            lastHeartbeatOk.set(true);
            lastHeartbeatAt.set(Instant.now());
            lastHeartbeatSuccessNanos.set(processingEnabled ? regStartNanos : 0L);

            this.notifyScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon(true).name("varde-notify-" + id).unstarted(r));
            boolean shouldListen = processingEnabled && listenNotifications && !enabledWorkerTopics.isEmpty();
            this.wakeUpBus = new WakeUpBus(rawDataSource, id, listenNotifications, shouldListen, notifyScheduler,
                this::wakeTopic, this::wakeOnePerTopic, WakeUpBus.DEFAULT_COALESCE_WINDOW, schema.notifyChannel());
            this.wakeUpBus.start();

            if (!processingEnabled) {
                return;
            }

            startExtensions();

            this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon(true).name("varde-hb-" + id).unstarted(r));
            this.maintenanceScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon(true).name("varde-maint-" + id).unstarted(r));
            this.deadlineScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                Thread.ofPlatform().daemon(true).name("varde-deadline-" + id).unstarted(r));
            this.workerExecutor = Executors.newVirtualThreadPerTaskExecutor();

            long hbMs = heartbeatInterval.toMillis();
            var _ = heartbeatScheduler.scheduleWithFixedDelay(this::runHeartbeatTick, hbMs, hbMs, TimeUnit.MILLISECONDS);

            // Partition DDL only when this node manages partitions; the short-retention purge and stopped-node prune are DML and always run
            var _ = maintenanceScheduler.scheduleWithFixedDelay(this::runMaintenance, 1, 6, TimeUnit.HOURS);

            this.housekeeperThread = Thread.ofVirtual().name("varde-housekeeper-" + id).start(this::housekeepLoop);

            for (TopicRegistration<?> reg : registrations) {
                if (reg.hasWorker() && enabledWorkerTopics.contains(reg.ref().name())) {
                    short tid = Objects.requireNonNull(topicIds.get(reg.ref().name()));
                    startTopicWorker(tid, reg);
                }
            }
        } catch (Throwable t) {
            if (workerExecutor != null) {
                workerExecutor.shutdownNow();
                workerExecutor = null;
            }
            if (heartbeatScheduler != null) {
                heartbeatScheduler.shutdownNow();
                heartbeatScheduler = null;
            }
            if (maintenanceScheduler != null) {
                maintenanceScheduler.shutdownNow();
                maintenanceScheduler = null;
            }
            if (deadlineScheduler != null) {
                deadlineScheduler.shutdownNow();
                deadlineScheduler = null;
            }
            if (housekeeperThread != null) {
                housekeeperThread.interrupt();
                housekeeperThread = null;
            }
            closeStartedExtensions();
            if (wakeUpBus != null) {
                wakeUpBus.close();
                wakeUpBus = null;
            }
            if (notifyScheduler != null) {
                notifyScheduler.shutdownNow();
                notifyScheduler = null;
            }
            // L7: Reset started flag if startup fails so caller can retry or inspect cleanly
            started.set(false);
            throw t;
        }
    }

    private void startExtensions() {
        if (extensions.isEmpty()) {
            return;
        }
        Map<String, TopicOptions> activeWorkerTopics = new LinkedHashMap<>();
        for (TopicRegistration<?> reg : registrations) {
            String name = reg.ref().name();
            if (reg.hasWorker() && enabledWorkerTopics.contains(name) && reg.options() != null) {
                activeWorkerTopics.put(name, reg.options());
            }
        }
        Map<String, TopicOptions> unmodifiableTopics = Collections.unmodifiableMap(activeWorkerTopics);
        ExtensionContext ctx = new ExtensionContext() {
            @Override
            public DataSource dataSource() {
                return dataSource;
            }

            @Override
            public long nodeId() {
                return nodeId.get();
            }

            @Override
            public InstantSource clock() {
                return VardeEngine.this::engineNow;
            }

            @Override
            public Duration clockOffset() {
                return currentClockOffset();
            }

            @Override
            public boolean migrateSchema() {
                return migrateSchema;
            }

            @Override
            public VardeAdmin admin() {
                return VardeEngine.this.admin();
            }

            @Override
            public Map<String, TopicOptions> workerTopics() {
                return unmodifiableTopics;
            }

            @Override
            public void wakeTopic(String topic) {
                wakeTopicForGate(Objects.requireNonNull(topic, "topic"));
            }

            @Override
            public void announceReady(String topic) {
                VardeEngine.this.announceReady(topic);
                wakeTopicForGate(topic);
            }
        };

        for (TopicExtension ext : extensions) {
            ext.onStart(ctx);
            startedExtensions.add(ext);
        }
    }

    private void closeStartedExtensions() {
        List<TopicExtension> toClose = new ArrayList<>(startedExtensions);
        startedExtensions.clear();
        for (int i = toClose.size() - 1; i >= 0; i--) {
            TopicExtension ext = toClose.get(i);
            try {
                ext.onClose();
            } catch (Throwable t) {
                if (isFatalError(t)) {
                    throw (Error) t;
                }
                log.warn("Extension '{}' onClose() failed: {}", ext.name(), t.getMessage());
            }
        }
    }

    private Duration currentClockOffset() {
        Duration offset = clockOffsetSupplier.get();
        return offset != null ? offset : Duration.ZERO;
    }

    private Instant engineNow() {
        Duration offset = currentClockOffset();
        return offset.isZero() ? Instant.now() : Instant.now().plus(offset);
    }

    private <T> void startTopicWorker(short topicId, TopicRegistration<T> reg) {
        PayloadCodec<T> codec = resolveCodec(reg.ref().payloadType());
        TopicOptions options = Objects.requireNonNull(reg.options(), "Worker topic requires TopicOptions");
        String topicName = reg.ref().name();

        List<ClaimGate> claimGates = new ArrayList<>();
        List<TaskInterceptor> taskInterceptors = new ArrayList<>();
        List<BatchInterceptor> batchInterceptors = new ArrayList<>();
        for (TopicExtension ext : startedExtensions) {
            if (!ext.appliesTo(topicName, options)) {
                continue;
            }
            ClaimGate gate = ext.claimGate(topicName, options);
            if (gate != null) {
                claimGates.add(gate);
            }
            if (reg.singleHandler() != null) {
                TaskInterceptor ti = ext.taskInterceptor(topicName, options);
                if (ti != null) {
                    taskInterceptors.add(ti);
                }
            } else if (reg.batchHandler() != null) {
                BatchInterceptor bi = ext.batchInterceptor(topicName, options);
                if (bi != null) {
                    batchInterceptors.add(bi);
                }
            }
        }

        TaskHandler<T> effectiveSingle = wrapSingleHandler(reg.singleHandler(), taskInterceptors);
        BatchHandler<T> effectiveBatch = wrapBatchHandler(reg.batchHandler(), batchInterceptors);
        TopicWorker<T> worker = new TopicWorker<>(
            topicId,
            reg.ref(),
            options,
            effectiveSingle,
            effectiveBatch,
            codec,
            List.copyOf(claimGates)
        );
        workersByTopicId.put(topicId, worker);
        worker.start();
    }

    private static <T> @Nullable TaskHandler<T> wrapSingleHandler(
        @Nullable TaskHandler<T> handler,
        List<TaskInterceptor> interceptors
    ) {
        if (handler == null || interceptors.isEmpty()) {
            return handler;
        }
        TaskHandler<T> current = handler;
        for (int i = interceptors.size() - 1; i >= 0; i--) {
            TaskInterceptor interceptor = interceptors.get(i);
            TaskHandler<T> next = current;
            current = task -> interceptor.intercept(task, () -> next.handle(task));
        }
        return current;
    }

    private static <T> @Nullable BatchHandler<T> wrapBatchHandler(
        @Nullable BatchHandler<T> handler,
        List<BatchInterceptor> interceptors
    ) {
        if (handler == null || interceptors.isEmpty()) {
            return handler;
        }
        BatchHandler<T> current = handler;
        for (int i = interceptors.size() - 1; i >= 0; i--) {
            BatchInterceptor interceptor = interceptors.get(i);
            BatchHandler<T> next = current;
            current = batch -> interceptor.intercept(batch, () -> next.handle(batch));
        }
        return current;
    }

    @Override
    public boolean isRunning() {
        return started.get() && !draining.get() && !closed.get() && !isFenced();
    }

    /** True from {@link #start()} until {@link #close()}, even if fenced (L7: ensures Spring always calls stop()). */
    public boolean isLifecycleActive() {
        return started.get() && !closed.get();
    }

    @Override
    public boolean isHealthy() {
        return isRunning() && lastHeartbeatOk.get();
    }

    /** H8: Checks both DB-reported fencing and local lease deadline watchdog. */
    private boolean isFenced() {
        if (fenced.get()) {
            return true;
        }
        if (!started.get() || closed.get()) {
            return false;
        }
        long lastOk = lastHeartbeatSuccessNanos.get();
        if (lastOk == 0L) {
            return false;
        }
        long marginNanos = Math.max(heartbeatInterval.toNanos(), nodeLease.toNanos() / 4);
        long maxSilentNanos = Math.max(heartbeatInterval.toNanos(), nodeLease.toNanos() - marginNanos);
        if (System.nanoTime() - lastOk > maxSilentNanos) {
            if (fenced.compareAndSet(false, true)) {
                lastHeartbeatOk.set(false);
                log.error("Varde node {} locally self-fenced: heartbeat silent longer than lease safety margin", nodeId.get());
                wakeAllTopicsForGate();
            }
            return true;
        }
        return false;
    }

    @Override
    public VardeHealth health() {
        boolean running = isRunning();
        boolean isFencedNow = isFenced();
        boolean hbOk = lastHeartbeatOk.get();
        Instant hbAt = lastHeartbeatAt.get();
        long id = nodeId.get();
        Map<String, Map<String, String>> extDiag = collectExtensionDiagnostics();
        if (!running || isFencedNow || !hbOk) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, hbOk, hbAt, List.of(), List.of(), extDiag);
        }
        // M11: Bounded tryAcquire so health probes never block indefinitely under worker saturation
        boolean acquired = false;
        try {
            acquired = dbInFlight.tryAcquire(2, TimeUnit.SECONDS);
            if (!acquired) {
                return new VardeHealth(VardeHealth.Status.DEGRADED, id, true, false, hbOk, hbAt,
                    List.of(), List.of("dbInFlight saturated"), extDiag);
            }
            return inTransactionDirect(dataSource, conn -> {
                List<String> missing = protocol.findMissingUpcomingPartitions(conn, 2);
                List<String> drifts = protocol.findTopicConfigDrifts(conn, registrations);
                VardeHealth.Status status = (missing.isEmpty() && drifts.isEmpty())
                    ? VardeHealth.Status.UP
                    : VardeHealth.Status.DEGRADED;
                return new VardeHealth(status, id, true, false, true, hbAt, missing, drifts, extDiag);
            });
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, false, hbAt, List.of(), List.of(), extDiag);
        } catch (RuntimeException e) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFencedNow, false, hbAt, List.of(), List.of(), extDiag);
        } finally {
            if (acquired) {
                dbInFlight.release();
            }
        }
    }

    private Map<String, Map<String, String>> collectExtensionDiagnostics() {
        if (startedExtensions.isEmpty()) {
            return Map.of();
        }
        Map<String, Map<String, String>> result = null;
        for (TopicExtension ext : startedExtensions) {
            try {
                Map<String, String> diag = ext.diagnostics();
                if (diag != null && !diag.isEmpty()) {
                    if (result == null) {
                        result = new LinkedHashMap<>();
                    }
                    Map<String, String> existing = result.get(ext.name());
                    if (existing == null) {
                        result.put(ext.name(), new LinkedHashMap<>(diag));
                    } else {
                        existing.putAll(diag);
                    }
                }
            } catch (Throwable t) {
                if (isFatalError(t)) {
                    throw (Error) t;
                }
                log.debug("Extension '{}' diagnostics() failed: {}", ext.name(), t.getMessage());
            }
        }
        return result != null ? result : Map.of();
    }

    @Override
    public String schema() {
        return schema.name();
    }

    /** The Postgres schema this engine's tables live in. */
    public SqlSchema sqlSchema() {
        return schema;
    }

    /** Returns the names of topics registered on this node. */
    public List<String> registeredTopicNames() {
        List<String> names = new ArrayList<>(registrations.size());
        for (TopicRegistration<?> reg : registrations) {
            names.add(reg.ref().name());
        }
        return List.copyOf(names);
    }

    /** Returns the names of topics actively processed by local workers on this node. */
    public Set<String> processingTopicNames() {
        return enabledWorkerTopics;
    }

    /** Returns the effective {@link TopicOptions} for a registered topic, or null if not registered. */
    public @Nullable TopicOptions registeredTopicOptions(String topicName) {
        for (TopicRegistration<?> reg : registrations) {
            if (reg.ref().name().equals(topicName)) {
                return reg.options();
            }
        }
        return null;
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
        drafts = interceptPush(drafts, PushInterceptor.PushContext.producer());
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction tx = activeTx.get();
            Optional<Connection> boundConn = tx.connection();
            if (boundConn.isPresent()) {
                // H7: Do not cache newly created topic IDs while inside a caller tx that may roll back
                PushOutcome outcome = pushOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), drafts, false);
                tx.afterCommit(() -> announceCommitted(outcome));
                return outcome.results();
            }
            // M12: Active transaction belongs to another DataSource/manager -> fail fast rather than silently splitting tx
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        PreparedPush<T> prepared = preparePush(drafts, null, null, null);
        PushOutcome outcome = isSingleStatementPush(prepared)
            // One statement is atomic on its own: skip the separate COMMIT round trip
            ? inAutoCommit(dataSource, conn -> executePush(conn, prepared, true))
            : inTransaction(dataSource, conn -> executePush(conn, prepared, true));
        notifyAfterPush(outcome);
        return outcome.results();
    }

    @Override
    public BatchResult pushBatch(BatchDraft batch) {
        Objects.requireNonNull(batch, "batch");
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction tx = activeTx.get();
            Optional<Connection> boundConn = tx.connection();
            if (boundConn.isPresent()) {
                List<PushOutcome> outcomes = new ArrayList<>();
                BatchResult result = pushBatchOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), batch, null, null, null, outcomes);
                tx.afterCommit(() -> outcomes.forEach(this::announceCommitted));
                return result;
            }
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        List<PushOutcome> outcomes = new ArrayList<>();
        BatchResult result = inTransaction(dataSource, conn -> {
            outcomes.clear();
            return pushBatchOnConnection(conn, batch, null, null, null, outcomes);
        });
        outcomes.forEach(this::announceCommitted);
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
                return cancelPendingOnConnection(SchemaJdbc.wrap(boundConn.get(), schema), topic.name(), identifier);
            }
            throw new VardeException("Active transaction is not bound to Varde's DataSource");
        }
        return inTransaction(dataSource, conn -> cancelPendingOnConnection(conn, topic.name(), identifier));
    }

    private int cancelPendingOnConnection(Connection conn, String topicName, String identifier) {
        try {
            // Read-only lookup: a topic that was never pushed to has nothing to cancel
            Short topicId = topicIds.get(topicName);
            if (topicId == null) {
                topicId = protocol.findTopicId(conn, topicName);
                if (topicId == null) {
                    return 0;
                }
            }
            // No wake-up needed: removing never-claimed tasks never makes other work claimable
            return protocol.cancelPending(conn, topicId, identifier);
        } catch (SQLException e) {
            throw new VardeException("Failed to cancel pending tasks on topic " + topicName, e);
        }
    }

    @Override
    public Pusher on(Connection callerConnection) {
        Objects.requireNonNull(callerConnection, "connection");
        Connection connection = SchemaJdbc.wrap(callerConnection, schema);
        return new Pusher() {
            // Pushes made inside the caller's open transaction, announced by afterCommit()
            private final java.util.Queue<PushOutcome> pending = new java.util.concurrent.ConcurrentLinkedQueue<>();

            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return pushAll(List.of(draft)).getFirst();
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                if (drafts.isEmpty()) {
                    return List.of();
                }
                PushOutcome outcome = pushOnConnection(
                    connection, interceptPush(drafts, PushInterceptor.PushContext.producer()), false);
                if (isAutoCommit(connection)) {
                    // Already committed: wake workers now, exactly like a push outside any transaction
                    announceCommitted(outcome);
                } else {
                    pending.add(outcome);
                }
                return outcome.results();
            }

            @Override
            public BatchResult pushBatch(BatchDraft batch) {
                Objects.requireNonNull(batch, "batch");
                List<PushOutcome> outcomes = new ArrayList<>();
                if (!isAutoCommit(connection)) {
                    BatchResult result = pushBatchOnConnection(connection, batch, null, null, null, outcomes);
                    pending.addAll(outcomes);
                    return result;
                }
                // Children must not become claimable before they are linked to the batch: one transaction
                BatchResult result;
                try {
                    connection.setAutoCommit(false);
                    try {
                        result = pushBatchOnConnection(connection, batch, null, null, null, outcomes);
                        connection.commit();
                    } catch (RuntimeException | SQLException e) {
                        connection.rollback();
                        throw e;
                    } finally {
                        connection.setAutoCommit(true);
                    }
                } catch (SQLException e) {
                    throw new VardeException("Failed to push batch", e);
                }
                outcomes.forEach(VardeEngine.this::announceCommitted);
                return result;
            }

            @Override
            public int cancelPending(TopicRef<?> topic, String identifier) {
                Objects.requireNonNull(topic, "topic");
                Objects.requireNonNull(identifier, "identifier");
                return cancelPendingOnConnection(connection, topic.name(), identifier);
            }

            @Override
            public void afterCommit() {
                PushOutcome outcome = pending.poll();
                while (outcome != null) {
                    announceCommitted(outcome);
                    outcome = pending.poll();
                }
            }
        };
    }

    private List<PushInterceptor> pushInterceptors(String topic) {
        if (extensions.isEmpty()) {
            return List.of();
        }
        return pushInterceptorsByTopic.computeIfAbsent(topic, t -> {
            TopicOptions options = registeredTopicOptions(t);
            List<PushInterceptor> chain = new ArrayList<>();
            for (TopicExtension ext : extensions) {
                PushInterceptor interceptor = ext.pushInterceptor(t, options);
                if (interceptor != null) {
                    chain.add(interceptor);
                }
            }
            return List.copyOf(chain);
        });
    }

    /**
     * Runs each draft through its topic's {@link PushInterceptor}s. Returns {@code drafts} itself when no
     * interceptor applies, so pushes without interceptors allocate nothing extra.
     */
    private <T> List<TaskDraft<T>> interceptPush(List<TaskDraft<T>> drafts, PushInterceptor.PushContext context) {
        if (extensions.isEmpty()) {
            return drafts;
        }
        List<TaskDraft<T>> out = null;
        for (int i = 0; i < drafts.size(); i++) {
            TaskDraft<T> draft = Objects.requireNonNull(drafts.get(i), "draft");
            List<PushInterceptor> chain = pushInterceptors(draft.topic().name());
            if (chain.isEmpty()) {
                if (out != null) {
                    out.add(draft);
                }
                continue;
            }
            if (out == null) {
                out = new ArrayList<>(drafts.size());
                out.addAll(drafts.subList(0, i));
            }
            TaskDraft<T> current = draft;
            for (PushInterceptor interceptor : chain) {
                TaskDraft<?> next = Objects.requireNonNull(
                    interceptor.beforePush(current, context), "PushInterceptor returned null");
                if (!next.topic().equals(current.topic())) {
                    throw new IllegalStateException("PushInterceptor must not change a draft's topic ("
                        + current.topic().name() + " -> " + next.topic().name() + ")");
                }
                @SuppressWarnings("unchecked") // same TopicRef, so same payload type
                TaskDraft<T> typed = (TaskDraft<T>) next;
                current = typed;
            }
            out.add(current);
        }
        return out != null ? out : drafts;
    }

    private void announceCommitted(PushOutcome outcome) {
        topicIds.putIfAbsent(outcome.topicName(), outcome.topicId());
        notifyAfterPush(outcome);
    }

    private static boolean isAutoCommit(Connection connection) {
        try {
            return connection.getAutoCommit();
        } catch (SQLException e) {
            // Unknown: assume an open transaction, so the caller's afterCommit() (or the next poll) wakes workers
            return false;
        }
    }

    @Override
    public VardeAdmin admin() {
        return new AdminImpl();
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
            Optional<Short> stored = inTransaction(dataSource, conn -> Optional.ofNullable(protocol.findTopicId(conn, topicName)));
            if (stored.isEmpty()) {
                return; // no such topic, so nothing can be queued on it
            }
            topicId = stored.get();
            topicIds.putIfAbsent(topicName, topicId);
        }
        announceTopic(topicId);
    }

    private void announceTopic(short topicId) {
        WakeUpBus bus = wakeUpBus;
        if (bus != null) {
            bus.announceReady(topicId);
        } else {
            wakeTopic(topicId);
        }
    }

    private void announceTopics(Collection<Short> topicIdsToWake) {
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
            PostgresProtocol.HousekeepResult res = inAutoCommit(dataSource, conn -> protocol.promoteAndExpire(conn, 500));
            announceTopics(res.topicIds());
            return res.promoted() + res.expiredTtl() + res.requeued();
        } finally {
            housekeepExecLock.unlock();
        }
    }

    /**
     * Test hook: advances (or, with a negative {@code delta}, rewinds) a simulated DB clock offset and
     * shifts this node's lease by the same amount while holding the heartbeat lock, so concurrent
     * heartbeat ticks cannot overwrite {@code expires_at} with the old clock and fence the node.
     */
    public void advanceSimulatedClock(Duration delta, Runnable advanceClockOffset) {
        Objects.requireNonNull(delta, "delta");
        Objects.requireNonNull(advanceClockOffset, "advanceClockOffset");
        // The heartbeat lock keeps heartbeat ticks out, but housekeeping on other threads judges this
        // node's lease against the clock it read when its pass began, and marks the node stopped if the
        // lease looks expired. Moving forward is safe when the lease is extended before the clock moves:
        // a stale (earlier) clock only makes the lease look longer. Moving back is not: a pass that read
        // the old, later clock and then sees the shrunken lease would stop the node. So a rewind also
        // excludes housekeeping passes, and moves the clock before shrinking the lease.
        boolean backwards = delta.isNegative();
        if (backwards) {
            housekeepExecLock.lock();
        }
        heartbeatLock.lock();
        try {
            if (backwards) {
                advanceClockOffset.run();
            }
            long id = nodeId.get();
            if (id > 0 && !closed.get() && !isFenced()) {
                inTransactionDirect(heartbeatDataSource, conn -> {
                    try (var ps = conn.prepareStatement(
                        "UPDATE varde.node SET expires_at = expires_at + (? * interval '1 millisecond') "
                            + "WHERE id = ? AND stopped_at IS NULL")) {
                        ps.setLong(1, delta.toMillis());
                        ps.setLong(2, id);
                        return ps.executeUpdate();
                    }
                });
                lastHeartbeatSuccessNanos.set(System.nanoTime());
            }
            if (!backwards) {
                advanceClockOffset.run();
            }
        } finally {
            heartbeatLock.unlock();
            if (backwards) {
                housekeepExecLock.unlock();
            }
        }
        runHousekeepingOnce();
        wakeHousekeeper();
    }

    /** Current simulated DB clock offset (zero unless a test clock is attached). */
    public Duration clockOffset() {
        return currentClockOffset();
    }

    /**
     * Test hook: true when no worker on this node is executing, committing, or inside its claim
     * window, and no claimed or prefetched task is awaiting its completion commit.
     */
    public boolean isQuiescent() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            if (worker.busyCount() > 0) {
                return false;
            }
        }
        return claimedInFlight.isEmpty();
    }

    /**
     * Test hook: deletes every task in {@code run_queue}, {@code dead_letter}, {@code task_outcome}
     * and {@code task_body}, and resumes paused topics. Topics and nodes are kept. Callers must hold
     * every topic and wait for {@link #isQuiescent()} first so no worker is mid-claim or mid-commit.
     */
    public void purgeTaskStateForTests() {
        inTransaction(dataSource, conn -> {
            try (var st = conn.createStatement()) {
                st.execute("DELETE FROM varde.run_queue");
                st.execute("DELETE FROM varde.dead_letter");
                st.execute("DELETE FROM varde.task_outcome");
                st.execute("DELETE FROM varde.task_attempt_error");
                st.execute("DELETE FROM varde.task_body");
                st.execute("DELETE FROM varde.batch");
                return st.executeUpdate("UPDATE varde.topic SET paused_at = NULL WHERE paused_at IS NOT NULL");
            }
        });
        pendingProgress.clear();
        orphanCandidates.clear();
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

    /** Test hook: installs an in-memory claim hold predicate (true = hold topic) and returns the previous one. */
    public @Nullable Predicate<String> setTopicHold(@Nullable Predicate<String> holdPredicate) {
        Predicate<String> previous = testHoldTopic.getAndSet(holdPredicate);
        wakeAllTopicsForGate();
        return previous;
    }

    /** Test hook: true if the given topic is currently held back from claiming in memory. */
    public boolean isTopicHeld(String topicName) {
        Predicate<String> hold = testHoldTopic.get();
        return hold != null && hold.test(topicName);
    }

    /** Test hook: installs a predicate that rolls back and requeues a batch's completion to simulate a pre-commit crash. */
    public void setLoseCommitPredicate(@Nullable BiPredicate<String, List<Long>> predicate) {
        testLoseCommit.set(predicate);
    }

    /** Test hook: observes every committed push (both direct pushes and staged handler pushes). */
    public void addPushCaptureListener(PushCaptureListener listener) {
        pushCaptureListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Test hook: true while any topic worker on this node is executing or committing a batch. */
    public boolean hasInFlightWorkers() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            if (worker.inFlightCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /** Test hook: true while a topic worker for {@code topicName} on this node is executing or committing a batch. */
    public boolean hasInFlightWorkers(String topicName) {
        Short tid = topicIds.get(topicName);
        if (tid == null) {
            return false;
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        return worker != null && worker.inFlightCount() > 0;
    }

    /**
     * Test hook: true while any slot of {@code topicName}'s workers is claiming (past its hold check) or executing.
     * Once this is false after a hold was installed, no slot can claim that topic until the hold lifts.
     */
    public boolean hasBusyWorkers(String topicName) {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            if (worker.topicName().equals(topicName) && worker.busyCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /**
     * Test hook: true while any topic worker other than {@code allowedTopic} is executing or committing a batch,
     * or is between its topic-hold check and starting a batch (so it may still claim despite a newly set hold).
     */
    public boolean hasInFlightWorkersOtherThan(String allowedTopic) {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            if (!worker.topicName().equals(allowedTopic) && worker.busyCount() > 0) {
                return true;
            }
        }
        return false;
    }

    /** Test hook: cumulative number of claimed tasks across all workers on this node. */
    public long totalClaimsCount() {
        long sum = 0;
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            sum += worker.totalClaimsCount();
        }
        return sum;
    }

    /** Test hook: wakes all topic workers immediately (including workers deferred by a ClaimGate). */
    public void wakeAllWorkers() {
        wakeAllTopicsForGate();
    }

    /**
     * Test hook: returns how long all worker slots for {@code topicName} are currently deferred
     * by a {@link ClaimGate} relative to this engine's clock, or empty if not deferred.
     */
    public Optional<Duration> claimGateDeferDelay(String topicName) {
        Short tid = topicIds.get(topicName);
        if (tid == null) {
            return Optional.empty();
        }
        TopicWorker<?> worker = workersByTopicId.get(tid);
        if (worker == null) {
            return Optional.empty();
        }
        Instant now = engineNow();
        return worker.claimGateDeferredUntil()
            .map(until -> Duration.between(now, until))
            .filter(d -> !d.isNegative() && !d.isZero());
    }

    /** Test hook: returns the earliest scheduled run_at and DB clock for a topic, if any scheduled task exists. */
    public Optional<NextScheduledRun> nextScheduledRun(String topicName) {
        return inTransaction(dataSource, conn -> {
            Short tid = protocol.findTopicId(conn, topicName);
            if (tid == null) {
                return Optional.empty();
            }
            return protocol.nextScheduledRun(conn, tid)
                .map(n -> new NextScheduledRun(n.nextRunAt(), n.dbNow()));
        });
    }

    /** Listener notified after a push transaction commits (used by {@code VardeTester}). */
    @FunctionalInterface
    public interface PushCaptureListener {
        void onCommittedPush(TopicRef<?> topic, List<? extends TaskDraft<?>> drafts, List<PushResult> results);
    }

    /** Earliest scheduled task timestamp alongside current DB time (used by {@code VardeTester.drain}). */
    public record NextScheduledRun(Instant nextRunAt, Instant dbNow) {}

    @Override
    public void close() {
        if (!draining.compareAndSet(false, true)) {
            return;
        }
        // H3: Phase 1 of graceful shutdown — stop claiming new tasks, keep heartbeats & commits alive while draining!
        wakeAllTopicsForGate();
        wakeHousekeeper();

        if (workerExecutor != null) {
            workerExecutor.shutdown();
            try {
                if (!workerExecutor.awaitTermination(shutdownDrainTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    workerExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                workerExecutor.shutdownNow();
            }
        }

        // H3: Phase 2 — workers have drained; now tear down extensions, heartbeats, NOTIFY, maintenance, and unregister node
        closed.set(true);
        wakeHousekeeper();
        closeStartedExtensions();

        if (wakeUpBus != null) {
            wakeUpBus.close();
        }
        if (heartbeatScheduler != null) {
            heartbeatScheduler.shutdownNow();
        }
        if (maintenanceScheduler != null) {
            maintenanceScheduler.shutdownNow();
        }
        if (notifyScheduler != null) {
            notifyScheduler.shutdownNow();
        }
        if (deadlineScheduler != null) {
            deadlineScheduler.shutdownNow();
        }
        if (housekeeperThread != null) {
            housekeeperThread.interrupt();
        }

        long id = nodeId.get();
        if (id > 0 && !fenced.get()) {
            try {
                inTransactionDirect(heartbeatDataSource, conn -> protocol.unregisterNode(conn, id));
            } catch (RuntimeException e) {
                log.debug("Failed to unregister node {} on shutdown: {}", id, e.getMessage());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Push encoding & post-commit wake-up
    // -----------------------------------------------------------------------
    private <T> PushOutcome pushOnConnection(Connection conn, List<TaskDraft<T>> drafts, boolean allowCacheTopicId) {
        return executePush(conn, preparePush(drafts, null, null, null), allowCacheTopicId);
    }

    /**
     * Validates and encodes every draft before any SQL runs, so a bad draft fails the whole call without
     * leaving earlier chunks in a caller transaction that might still commit. The observer's system
     * metadata is captured and JSON-encoded once per call (all drafts share one topic), not per draft.
     */
    private <T> PreparedPush<T> preparePush(
        List<TaskDraft<T>> drafts,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, String> preCapturedSystemMeta
    ) {
        TopicRef<T> topic = drafts.getFirst().topic();
        for (int i = 1; i < drafts.size(); i++) {
            if (!drafts.get(i).topic().name().equals(topic.name())) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        PayloadCodec<T> codec = resolveCodec(topic.payloadType());
        String systemMetaJson = HeadersJson.encode(
            preCapturedSystemMeta != null ? preCapturedSystemMeta : safeCaptureSystemMeta(topic.name())
        );
        boolean hasReady = false;
        boolean hasScheduled = false;
        List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(drafts.size());
        for (TaskDraft<T> draft : drafts) {
            EncodedDraft ed = encodeDraft(topic.name(), codec, draft, parentId, rootId, systemMetaJson);
            hasReady |= ed.ready();
            hasScheduled |= ed.scheduled();
            encoded.add(ed.encoded());
        }
        return new PreparedPush<>(topic, drafts, encoded, hasReady, hasScheduled);
    }

    /**
     * True when the prepared push runs as exactly one SQL statement: one chunk of a single push kind, to a
     * topic whose id is already cached (so no create-if-missing statement precedes it).
     */
    private boolean isSingleStatementPush(PreparedPush<?> prepared) {
        return prepared.encoded().size() <= PUSH_CHUNK_SIZE
            && topicIds.containsKey(prepared.topic().name())
            && TaskPusher.isSingleStatement(prepared.encoded());
    }

    private <T> PushOutcome executePush(Connection conn, PreparedPush<T> prepared, boolean allowCacheTopicId) {
        TopicRef<T> topic = prepared.topic();
        List<PostgresProtocol.EncodedPush> encoded = prepared.encoded();
        try {
            short topicId = resolveOrCreateTopicId(conn, topic.name(), allowCacheTopicId);
            List<PushResult> results = new ArrayList<>(encoded.size());
            for (int from = 0; from < encoded.size(); from += PUSH_CHUNK_SIZE) {
                int to = Math.min(from + PUSH_CHUNK_SIZE, encoded.size());
                results.addAll(protocol.pushBatch(conn, topicId, encoded.subList(from, to)));
            }

            emitPushed(topic.name(), encoded, results);
            return new PushOutcome(
                topic, topicId, List.copyOf(prepared.drafts()), results, prepared.hasReady(), prepared.hasScheduled()
            );
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topic.name(), e);
        }
    }

    private record PreparedPush<T>(
        TopicRef<T> topic,
        List<TaskDraft<T>> drafts,
        List<PostgresProtocol.EncodedPush> encoded,
        boolean hasReady,
        boolean hasScheduled
    ) {}

    private <T> EncodedDraft encodeDraft(
        String topicName,
        PayloadCodec<T> codec,
        TaskDraft<T> draft,
        @Nullable Long parentId,
        @Nullable Long rootId,
        String systemMetaJson
    ) {
        validateNoNul(draft.identifier(), "identifier");
        Instant runAt = draft.runAt();
        Long delayMicros = null;
        if (draft.delay() != null && !draft.delay().isZero()) {
            delayMicros = durationToMicros(clampDelay(draft.delay()));
        }
        Long ttlMicros = null;
        if (draft.ttl() != null) {
            ttlMicros = durationToMicros(clampDelay(draft.ttl()));
        }
        boolean ready = runAt == null && delayMicros == null;
        boolean scheduled = !ready;
        byte[] bytes = draft.payload() != null ? codec.encode(draft.payload()) : null;
        if (maxPayloadBytes > 0 && bytes != null && bytes.length > maxPayloadBytes) {
            throw new IllegalArgumentException(
                "Encoded payload for topic '" + topicName + "' is " + bytes.length
                    + " bytes, exceeding maxPayloadBytes=" + maxPayloadBytes);
        }
        PostgresProtocol.EncodedPush encoded = new PostgresProtocol.EncodedPush(
            draft.identifier(),
            codec.contentType(),
            bytes,
            HeadersJson.encode(draft.headers()),
            systemMetaJson,
            draft.insertion() == Insertion.COALESCE,
            draft.priority(),
            draft.dedupKey(),
            runAt,
            null,
            parentId,
            rootId,
            delayMicros,
            ttlMicros
        );
        return new EncodedDraft(encoded, ready, scheduled);
    }

    private static long durationToMicros(Duration d) {
        long micros = d.getSeconds() * 1_000_000L + (d.getNano() / 1_000L);
        return (micros == 0L && d.isPositive()) ? 1L : micros;
    }

    private static final BatchDraft.Result[] BATCH_SLOTS = {
        BatchDraft.Result.COMPLETED, BatchDraft.Result.EXHAUSTED, BatchDraft.Result.DISCARDED, BatchDraft.Result.CANCELLED
    };

    /**
     * Pushes a batch's children (grouped by topic, in one statement per topic and chunk) and its
     * callbacks, then links and holds them in {@code varde.batch}. Must run inside a transaction:
     * children would otherwise be claimable before they count. Children's push outcomes are added to
     * {@code outcomes} for the post-commit wake-up; held callbacks are not, as they are not ready.
     */
    private BatchResult pushBatchOnConnection(
        Connection conn,
        BatchDraft batch,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, Map<String, String>> metaByTopic,
        List<PushOutcome> outcomes
    ) {
        try {
            long batchId = batchStore.nextId(conn);
            List<TaskDraft<?>> children = batch.children();
            PushResult[] results = new PushResult[children.size()];
            Map<String, List<Integer>> byTopic = new LinkedHashMap<>();
            for (int i = 0; i < children.size(); i++) {
                byTopic.computeIfAbsent(children.get(i).topic().name(), _ -> new ArrayList<>()).add(i);
            }
            for (Map.Entry<String, List<Integer>> group : byTopic.entrySet()) {
                List<TaskDraft<Object>> drafts = new ArrayList<>(group.getValue().size());
                for (int idx : group.getValue()) {
                    drafts.add(erase(children.get(idx)));
                }
                Map<String, String> meta = metaByTopic != null ? metaByTopic.get(group.getKey()) : null;
                PushOutcome out = executePush(conn, preparePush(drafts, parentId, rootId, meta), false);
                outcomes.add(out);
                for (int k = 0; k < drafts.size(); k++) {
                    results[group.getValue().get(k)] = out.results().get(k);
                }
            }
            long[] childIds = new long[children.size()];
            for (int i = 0; i < results.length; i++) {
                if (results[i].status() != PushResult.Status.ENQUEUED) {
                    throw new VardeException("Batch child " + children.get(i).identifier() + " was not enqueued: "
                        + results[i].status());
                }
                childIds[i] = results[i].taskId();
            }

            if (children.isEmpty()) {
                // Nothing to wait for: finished at once, and the completed callback is pushed ready
                TaskDraft<?> cb = batch.callback(BatchDraft.Result.COMPLETED);
                Long cbId = null;
                if (cb != null) {
                    PushOutcome out = pushBatchCallback(conn, cb, batchId, parentId, rootId, metaByTopic);
                    outcomes.add(out);
                    cbId = out.results().getFirst().taskId();
                }
                batchStore.createEmpty(conn, batchId, cbId);
                return new BatchResult(batchId, List.of());
            }

            IdentityHashMap<TaskDraft<?>, Long> idByDraft = new IdentityHashMap<>();
            @Nullable Long[] slots = new @Nullable Long[BATCH_SLOTS.length];
            List<Long> held = new ArrayList<>();
            for (int s = 0; s < BATCH_SLOTS.length; s++) {
                TaskDraft<?> cb = batch.callback(BATCH_SLOTS[s]);
                if (cb == null) {
                    continue;
                }
                Long id = idByDraft.get(cb);
                if (id == null) {
                    id = pushBatchCallback(conn, cb, batchId, parentId, rootId, metaByTopic).results().getFirst().taskId();
                    idByDraft.put(cb, id);
                    held.add(id);
                }
                slots[s] = id;
            }
            long[] heldIds = new long[held.size()];
            for (int i = 0; i < heldIds.length; i++) {
                heldIds[i] = held.get(i);
            }
            batchStore.create(conn, batchId, childIds, slots, heldIds);
            return new BatchResult(batchId, Arrays.asList(results));
        } catch (SQLException e) {
            throw new VardeException("Failed to push batch", e);
        }
    }

    private PushOutcome pushBatchCallback(
        Connection conn,
        TaskDraft<?> callback,
        long batchId,
        @Nullable Long parentId,
        @Nullable Long rootId,
        @Nullable Map<String, Map<String, String>> metaByTopic
    ) {
        TaskDraft<Object> base = erase(callback);
        TaskDraft<Object> stamped = TaskDraft.builder(base.topic(), base.identifier())
            .payload(base.payload())
            .priority(base.priority())
            .headers(base.headers())
            .header(BatchDraft.BATCH_ID_HEADER, Long.toString(batchId))
            .build();
        Map<String, String> meta = metaByTopic != null ? metaByTopic.get(base.topic().name()) : null;
        return executePush(conn, preparePush(List.of(stamped), parentId, rootId, meta), false);
    }

    @SuppressWarnings("unchecked")
    private static TaskDraft<Object> erase(TaskDraft<?> draft) {
        return (TaskDraft<Object>) draft;
    }

    private void pushStagedBatches(
        Connection conn,
        List<? extends ActiveTaskHandle<?>> succeededHandles,
        List<PushOutcome> committedPushes
    ) {
        for (ActiveTaskHandle<?> h : succeededHandles) {
            for (StagedBatch staged : h.stagedBatches()) {
                pushBatchOnConnection(
                    conn, staged.batch(), staged.parentId(), staged.rootId(), staged.metaByTopic(), committedPushes
                );
            }
        }
    }

    private <C> PushOutcome pushStaged(Connection conn, StagedPush<C> staged) {
        return executePush(
            conn, preparePush(staged.drafts(), staged.parentId(), staged.rootId(), staged.systemMeta()), false
        );
    }

    /**
     * Groups staged child pushes across all succeeded tasks in a batch by target topic name so N tasks
     * pushing to the same downstream topic execute 1 batch push CTE (per {@code PUSH_CHUNK_SIZE}) instead
     * of N separate round trips, while preserving each draft's exact lineage and system metadata.
     */
    private void pushStagedBatched(
        Connection conn,
        List<? extends ActiveTaskHandle<?>> succeededHandles,
        List<PushOutcome> committedPushes
    ) {
        Map<String, List<StagedPush<?>>> byTopic = null;
        for (ActiveTaskHandle<?> h : succeededHandles) {
            List<StagedPush<?>> stagedList = h.stagedPushes();
            if (stagedList.isEmpty()) {
                continue;
            }
            if (byTopic == null) {
                byTopic = new LinkedHashMap<>();
            }
            for (StagedPush<?> staged : stagedList) {
                String targetTopic = staged.drafts().getFirst().topic().name();
                byTopic.computeIfAbsent(targetTopic, _ -> new ArrayList<>()).add(staged);
            }
        }
        if (byTopic == null) {
            return;
        }
        for (Map.Entry<String, List<StagedPush<?>>> entry : byTopic.entrySet()) {
            List<StagedPush<?>> group = entry.getValue();
            if (group.size() == 1) {
                committedPushes.add(pushStaged(conn, group.getFirst()));
            } else {
                pushStagedGroup(conn, entry.getKey(), group, committedPushes);
            }
        }
    }

    private void pushStagedGroup(
        Connection conn,
        String topicName,
        List<StagedPush<?>> group,
        List<PushOutcome> committedPushes
    ) {
        try {
            short topicId = resolveOrCreateTopicId(conn, topicName, false);
            int totalDrafts = 0;
            TopicRef<?> firstRef = group.getFirst().drafts().getFirst().topic();
            boolean sameTopicRef = true;
            for (StagedPush<?> staged : group) {
                totalDrafts += staged.drafts().size();
                if (!firstRef.equals(staged.drafts().getFirst().topic())) {
                    sameTopicRef = false;
                }
            }

            List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(totalDrafts);
            List<TaskDraft<?>> allDrafts = sameTopicRef ? new ArrayList<>(totalDrafts) : List.of();
            boolean hasReady = false;
            boolean hasScheduled = false;

            for (StagedPush<?> staged : group) {
                boolean[] flags = encodeStagedEntry(topicName, staged, encoded);
                hasReady |= flags[0];
                hasScheduled |= flags[1];
                if (sameTopicRef) {
                    allDrafts.addAll(staged.drafts());
                }
            }

            List<PushResult> results = new ArrayList<>(encoded.size());
            for (int from = 0; from < encoded.size(); from += PUSH_CHUNK_SIZE) {
                int to = Math.min(from + PUSH_CHUNK_SIZE, encoded.size());
                results.addAll(protocol.pushBatch(conn, topicId, encoded.subList(from, to)));
            }

            emitPushed(topicName, encoded, results);

            if (sameTopicRef) {
                committedPushes.add(new PushOutcome(
                    firstRef, topicId, List.copyOf(allDrafts), results, hasReady, hasScheduled
                ));
            } else {
                int offset = 0;
                for (int i = 0; i < group.size(); i++) {
                    StagedPush<?> staged = group.get(i);
                    int count = staged.drafts().size();
                    TopicRef<?> ref = staged.drafts().getFirst().topic();
                    committedPushes.add(new PushOutcome(
                        ref,
                        topicId,
                        staged.drafts(),
                        List.copyOf(results.subList(offset, offset + count)),
                        i == 0 && hasReady,
                        i == 0 && hasScheduled
                    ));
                    offset += count;
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topicName, e);
        }
    }

    private <C> boolean[] encodeStagedEntry(
        String topicName,
        StagedPush<C> staged,
        List<PostgresProtocol.EncodedPush> out
    ) {
        TopicRef<C> ref = staged.drafts().getFirst().topic();
        PayloadCodec<C> codec = resolveCodec(ref.payloadType());
        boolean hasReady = false;
        boolean hasScheduled = false;
        String systemMetaJson = HeadersJson.encode(staged.systemMeta());
        for (TaskDraft<C> draft : staged.drafts()) {
            EncodedDraft ed = encodeDraft(
                topicName, codec, draft, staged.parentId(), staged.rootId(), systemMetaJson
            );
            hasReady |= ed.ready();
            hasScheduled |= ed.scheduled();
            out.add(ed.encoded());
        }
        return new boolean[] { hasReady, hasScheduled };
    }

    private record EncodedDraft(PostgresProtocol.EncodedPush encoded, boolean ready, boolean scheduled) {}

    /** Reports one {@link TaskEvent.Pushed} per result; {@code encoded} and {@code results} are index-aligned. */
    private void emitPushed(String topicName, List<PostgresProtocol.EncodedPush> encoded, List<PushResult> results) {
        if (!eventsEnabled) {
            return;
        }
        for (int i = 0; i < results.size(); i++) {
            PostgresProtocol.EncodedPush e = encoded.get(i);
            PushResult r = results.get(i);
            emit(new TaskEvent.Pushed(topicName, r.taskId(), e.identifier(), r.status(), e.parentId(), e.rootId()));
        }
    }

    @SuppressWarnings("ReferenceEquality") // NOOP is a singleton sentinel
    private static boolean isNoop(VardeObserver observer) {
        return observer == VardeObserver.NOOP;
    }

    private void emit(TaskEvent event) {
        safeObserve(() -> observer.onEvent(event));
    }

    private void notifyAfterPush(PushOutcome outcome) {
        if (!pushCaptureListeners.isEmpty()) {
            for (PushCaptureListener listener : pushCaptureListeners) {
                listener.onCommittedPush(outcome.topicRef(), outcome.drafts(), outcome.results());
            }
        }
        if (outcome.hasReady() && wakeUpBus != null) {
            wakeUpBus.announceReady(outcome.topicId());
        } else if (outcome.hasReady()) {
            wakeTopic(outcome.topicId());
        }
        if (outcome.hasScheduled()) {
            wakeHousekeeper();
        }
    }

    private short resolveOrCreateTopicId(Connection conn, String topicName, boolean allowCache) throws SQLException {
        Short cached = topicIds.get(topicName);
        if (cached != null) {
            return cached;
        }
        // M1: Non-destructive create-if-missing; never overwrites a registered JVM's topic settings
        short id = protocol.getOrCreateTopic(conn, topicName);
        if (allowCache) {
            topicIds.put(topicName, id);
        }
        return id;
    }

    @SuppressWarnings("unchecked")
    private <T> PayloadCodec<T> resolveCodec(TypeRef<T> typeRef) {
        PayloadCodec<?> codec = codecs.codecFor(typeRef);
        if (codec == null) {
            throw new VardeException("No PayloadCodec registered for " + typeRef);
        }
        return (PayloadCodec<T>) codec;
    }

    // -----------------------------------------------------------------------
    // Heartbeat, local self-fencing & live-node orphan reconciliation (H1, H4, H8)
    // -----------------------------------------------------------------------
    private void runHeartbeatTick() {
        heartbeatLock.lock();
        try {
            runHeartbeatTickLocked();
        } finally {
            heartbeatLock.unlock();
        }
    }

    private void runHeartbeatTickLocked() {
        if (closed.get() || isFenced()) {
            return;
        }
        long id = nodeId.get();
        if (id <= 0) {
            return;
        }
        List<PostgresProtocol.ProgressUpdate> batch = drainProgressUpdates();
        long startNanos = System.nanoTime();
        try {
            // Single-statement tick in autoCommit: exactly 1 wire RTT per heartbeat
            PostgresProtocol.TickResult tick = inAutoCommitDirect(
                heartbeatDataSource,
                conn -> protocol.nodeTick(conn, id, nodeLease, batch)
            );
            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            safeObserve(() -> observer.onHeartbeat(tick.alive(), elapsed));
            if (!tick.alive()) {
                fenced.set(true);
                lastHeartbeatOk.set(false);
                log.error("Varde node {} lease expired or was stopped — node is now FENCED", id);
                wakeAllTopics();
                return;
            }
            lastHeartbeatOk.set(true);
            lastHeartbeatAt.set(Instant.now());
            // M-9: Anchor watchdog to tick start (before DB tx_now()) so slow ticks cannot over-estimate lease
            lastHeartbeatSuccessNanos.set(startNanos);

            for (Long cancelledId : tick.cancelRequestedIds()) {
                ActiveTaskHandle<?> handle = activeTasks.get(cancelledId);
                if (handle != null) {
                    handle.markCancelRequested();
                }
            }

            // H1: Reconcile DB-active rows owned by this node against local activeTasks map.
            // Require absence across 2 consecutive ticks so we never race an in-flight claim().
            reconcileOrphans(id, tick.activeTaskIds(), tick.activeClaims());
        } catch (RuntimeException e) {
            lastHeartbeatOk.set(false);
            safeObserve(() -> observer.onHeartbeat(false, Duration.ofNanos(System.nanoTime() - startNanos)));
            log.warn("Varde heartbeat tick failed for node {}: {}", id, e.getMessage());
            // Re-evaluate local watchdog immediately on failure
            var _ = isFenced();
        }
    }

    private void reconcileOrphans(long myNodeId, long[] dbActiveIds, int[] dbActiveClaims) {
        if (dbActiveIds.length == 0) {
            orphanCandidates.clear();
            return;
        }
        Set<Long> seenDb = ConcurrentHashMap.newKeySet(dbActiveIds.length);
        List<Long> toRequeueIds = null;
        List<Integer> toRequeueClaims = null;

        for (int i = 0; i < dbActiveIds.length; i++) {
            long taskId = dbActiveIds[i];
            int claims = dbActiveClaims[i];
            seenDb.add(taskId);
            if (activeTasks.containsKey(taskId) || claimedInFlight.contains(taskId)) {
                orphanCandidates.remove(taskId);
                continue;
            }
            Integer prevClaims = orphanCandidates.putIfAbsent(taskId, claims);
            if (prevClaims != null && prevClaims == claims) {
                if (toRequeueIds == null || toRequeueClaims == null) {
                    toRequeueIds = new ArrayList<>();
                    toRequeueClaims = new ArrayList<>();
                }
                toRequeueIds.add(taskId);
                toRequeueClaims.add(claims);
                orphanCandidates.remove(taskId);
            }
        }
        for (Long key : new ArrayList<>(orphanCandidates.keySet())) {
            if (!seenDb.contains(key)) {
                orphanCandidates.remove(key);
            }
        }

        if (toRequeueIds != null && toRequeueClaims != null && !toRequeueIds.isEmpty()) {
            long[] ids = new long[toRequeueIds.size()];
            int[] cls = new int[toRequeueClaims.size()];
            for (int i = 0; i < ids.length; i++) {
                ids[i] = toRequeueIds.get(i);
                cls[i] = toRequeueClaims.get(i);
            }
            try {
                int requeued = inTransactionDirect(heartbeatDataSource, conn -> protocol.requeueOrphans(conn, myNodeId, ids, cls));
                if (requeued > 0) {
                    log.warn("Reconciled {} orphaned active task(s) on node {}", requeued, myNodeId);
                    wakeAllTopics();
                }
            } catch (RuntimeException e) {
                log.debug("Failed to requeue orphaned tasks on node {}: {}", myNodeId, e.getMessage());
            }
        }
    }

    private List<PostgresProtocol.ProgressUpdate> drainProgressUpdates() {
        if (pendingProgress.isEmpty()) {
            return List.of();
        }
        List<PostgresProtocol.ProgressUpdate> updates = new ArrayList<>();
        for (Long key : new ArrayList<>(pendingProgress.keySet())) {
            PostgresProtocol.ProgressUpdate u = pendingProgress.remove(key);
            if (u != null) {
                updates.add(u);
            }
        }
        return updates;
    }

    // -----------------------------------------------------------------------
    // Event-driven housekeeper (sleeps until next_wake_at)
    // -----------------------------------------------------------------------
    private void housekeepLoop() {
        while (!draining.get() && !closed.get() && !isFenced()) {
            // Read the wake epoch BEFORE housekeeping so a delayed push or retry racing with this pass is not missed.
            long seen = housekeepEpoch.get();
            long sleepMs = 30_000L;
            try {
                PostgresProtocol.HousekeepResult res;
                housekeepExecLock.lock();
                try {
                    // Each housekeeping statement is atomic on its own (phase 2 is fenced), so no COMMIT RTT
                    res = inAutoCommit(
                        dataSource,
                        conn -> protocol.promoteAndExpire(conn, 500)
                    );
                    if (res.promoted() > 0 || res.expiredTtl() > 0 || res.requeued() > 0) {
                        safeObserve(() -> observer.onHousekeep(res.promoted(), res.expiredTtl(), res.requeued()));
                    }
                    // Promoted or requeued tasks may belong to topics processed on other nodes
                    announceTopics(res.topicIds());
                } finally {
                    housekeepExecLock.unlock();
                }
                if (res.promoted() >= 500 || res.expiredTtl() >= 500 || res.requeued() >= 500) {
                    continue;
                }
                if (res.nextWakeAt() != null) {
                    long delta = Duration.between(res.serverNow(), res.nextWakeAt()).toMillis();
                    sleepMs = Math.clamp(delta, 50L, 30_000L);
                }
            } catch (RuntimeException e) {
                if (!draining.get() && !closed.get()) {
                    log.warn("Housekeeper cycle failed: {}", e.getMessage());
                    sleepMs = 1_000L;
                }
            }

            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(sleepMs);
            housekeepLock.lock();
            try {
                while (remainingNanos > 0 && housekeepEpoch.get() == seen && !draining.get() && !closed.get() && !isFenced()) {
                    remainingNanos = housekeepWake.awaitNanos(remainingNanos);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } finally {
                housekeepLock.unlock();
            }
        }
    }

    /** Runs one partition maintenance pass (ensure upcoming + DETACH PARTITION CONCURRENTLY on expired). */
    public int maintainPartitionsOnce() {
        inTransactionVoid(dataSource, protocol::ensurePartitions);
        // Horizon = the longest retention any topic asks for (shorter topics are purged row by row)
        List<PostgresProtocol.ExpiredPartition> expired = inTransaction(
            dataSource,
            conn -> protocol.findExpiredPartitions(conn, 1)
        );
        if (expired.isEmpty()) {
            return 0;
        }
        long me = nodeId.get();
        boolean leased = inAutoCommit(dataSource, conn -> IndexMaintenance.tryAcquire(
            conn, IndexMaintenance.PARTITION_DETACH_LEASE, me, Duration.ZERO, MAINTENANCE_LEASE_STALE_AFTER));
        if (!leased) {
            return 0; // another node is detaching right now
        }
        try {
            return inAutoCommitDirect(maintenanceDataSource, conn -> {
                int dropped = 0;
                for (PostgresProtocol.ExpiredPartition part : expired) {
                    if (protocol.detachAndDropPartitionConcurrently(conn, part)) {
                        dropped++;
                    }
                }
                return dropped;
            });
        } finally {
            releaseLease(IndexMaintenance.PARTITION_DETACH_LEASE, me);
        }
    }

    /**
     * Rebuilds bloated or invalid {@code run_queue} indexes now, ignoring {@code reindexInterval} (but not
     * another node's run in progress). Returns the names of the rebuilt indexes.
     */
    public List<String> reindexOnce() {
        return reindex(Duration.ZERO).rebuilt();
    }

    /** Current size, estimated bloat and validity of every {@code run_queue} index. */
    public List<IndexMaintenance.IndexStat> indexStats() {
        return inAutoCommit(dataSource, IndexMaintenance::indexStats);
    }

    private IndexMaintenance.Report reindex(Duration minInterval) {
        long me = nodeId.get();
        boolean leased = inAutoCommit(dataSource, conn -> IndexMaintenance.tryAcquire(
            conn, IndexMaintenance.REINDEX_LEASE, me, minInterval, MAINTENANCE_LEASE_STALE_AFTER));
        if (!leased) {
            return IndexMaintenance.Report.SKIPPED;
        }
        try {
            return inAutoCommitDirect(maintenanceDataSource,
                conn -> IndexMaintenance.run(conn, reindexBloatThreshold, REINDEX_MIN_BYTES));
        } finally {
            releaseLease(IndexMaintenance.REINDEX_LEASE, me);
        }
    }

    private void releaseLease(String lease, long me) {
        try {
            inAutoCommit(dataSource, conn -> {
                IndexMaintenance.release(conn, lease, me);
                return Boolean.TRUE;
            });
        } catch (RuntimeException e) {
            // The lease goes stale after MAINTENANCE_LEASE_STALE_AFTER and is taken over then
            log.warn("Failed to release maintenance lease {}: {}", lease, e.getMessage());
        }
    }

    /**
     * Deletes outcomes (and their payload bodies) of topics whose retention is shorter than the longest
     * retention of any topic, which is what whole-partition drops honour. Returns the number of outcomes deleted.
     */
    public int purgeShortRetentionOnce() {
        int total = 0;
        int batch;
        do {
            batch = inTransaction(dataSource, conn -> protocol.purgeShortRetention(conn, PURGE_BATCH));
            total += batch;
        } while (batch >= PURGE_BATCH && !draining.get() && !closed.get());
        return total;
    }

    /**
     * Deletes {@code varde.node} rows that stopped (or whose lease expired) longer than the configured node
     * retention ago and that no claimed task references. Returns the number of node rows deleted.
     */
    public int pruneStoppedNodesOnce() {
        int total = 0;
        int batch;
        do {
            batch = inTransaction(dataSource, conn -> protocol.pruneStoppedNodes(conn, nodeRetention, PURGE_BATCH));
            total += batch;
        } while (batch >= PURGE_BATCH && !draining.get() && !closed.get());
        return total;
    }

    /**
     * Deletes dead letters older than their topic's dead-letter retention (topics without one keep theirs).
     * Returns the number of dead letters deleted.
     */
    public int purgeExpiredDeadLettersOnce() {
        int total = 0;
        int batch;
        do {
            batch = inTransaction(dataSource, conn -> protocol.purgeExpiredDeadLetters(conn, PURGE_BATCH));
            total += batch;
        } while (batch >= PURGE_BATCH && !draining.get() && !closed.get());
        return total;
    }

    /** Deletes attempt-error rows of finished tasks older than their topic's retention. Returns the rows deleted. */
    public int pruneAttemptErrorsOnce() {
        int total = 0;
        int batch;
        do {
            batch = inTransaction(dataSource, conn -> protocol.pruneAttemptErrors(conn, PURGE_BATCH));
            total += batch;
        } while (batch >= PURGE_BATCH && !draining.get() && !closed.get());
        return total;
    }

    private void runMaintenance() {
        if (draining.get() || closed.get() || isFenced()) {
            return;
        }
        if (managePartitions) {
            try {
                maintainPartitionsOnce();
            } catch (RuntimeException e) {
                log.warn("Partition maintenance failed: {}", e.getMessage());
            }
            if (!reindexInterval.isZero()) {
                try {
                    reindex(reindexInterval);
                } catch (RuntimeException e) {
                    log.warn("Index maintenance failed: {}", e.getMessage());
                }
            }
        }
        try {
            purgeShortRetentionOnce();
        } catch (RuntimeException e) {
            log.warn("Short-retention purge failed: {}", e.getMessage());
        }
        try {
            purgeExpiredDeadLettersOnce();
        } catch (RuntimeException e) {
            log.warn("Dead-letter retention purge failed: {}", e.getMessage());
        }
        try {
            pruneStoppedNodesOnce();
        } catch (RuntimeException e) {
            log.warn("Stopped-node prune failed: {}", e.getMessage());
        }
        try {
            pruneAttemptErrorsOnce();
        } catch (RuntimeException e) {
            log.warn("Attempt-error prune failed: {}", e.getMessage());
        }
        try {
            pruneFinishedBatchesOnce();
        } catch (RuntimeException e) {
            log.warn("Finished-batch prune failed: {}", e.getMessage());
        }
    }

    /** Deletes finished batches past the longest succeeded retention of any topic; returns the count. */
    public int pruneFinishedBatchesOnce() {
        int total = 0;
        int batch;
        do {
            batch = inTransaction(dataSource, conn -> batchStore.prune(conn, PURGE_BATCH));
            total += batch;
        } while (batch >= PURGE_BATCH && !draining.get() && !closed.get());
        return total;
    }

    private void wakeTopic(short topicId) {
        TopicWorker<?> worker = workersByTopicId.get(topicId);
        if (worker != null) {
            worker.wake();
        }
    }

    private void wakeTopicForGate(String topicName) {
        Short tid = topicIds.get(topicName);
        if (tid != null) {
            TopicWorker<?> worker = workersByTopicId.get(tid);
            if (worker != null) {
                worker.wakeForGate();
            }
        }
    }

    /** Wakes one idle slot per topic (used on LISTEN reconnect to avoid a full-concurrency stampede). */
    private void wakeOnePerTopic() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wake();
        }
    }

    /** Wakes every slot on every topic (shutdown/drain, fencing, hold toggles, and explicit test hooks). */
    private void wakeAllTopics() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wakeAll();
        }
    }

    private void wakeAllTopicsForGate() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wakeForGate();
        }
    }

    // -----------------------------------------------------------------------
    // Transaction helpers (C1 rollback on Throwable, H3 allow commits during drain)
    // -----------------------------------------------------------------------
    private <R> R inTransactionRetrying(DataSource ds, boolean allowDuringDrain, SqlWork<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (isFenced() || closed.get() || (!allowDuringDrain && draining.get())) {
                throw new VardeException("Aborted DB retry because node is fenced or closing");
            }
            try {
                return inTransaction(ds, work);
            } catch (VardeException e) {
                if (attempt >= 4 || !TransientSql.isTransient(e) || isFenced() || closed.get()
                    || (!allowDuringDrain && draining.get())) {
                    throw e;
                }
                log.debug("Transient DB error on attempt {}, backing off {}ms: {}", attempt, backoffMs, e.getMessage());
                sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 500L);
            }
        }
    }

    /**
     * Retrying single-statement variant of {@link #inTransactionRetrying}: runs {@code work} with
     * {@code autoCommit = true}, so the statement's own implicit transaction commits with its result and
     * no separate {@code COMMIT} round trip is paid.
     *
     * <p>Only for work that is atomic on its own: exactly one data-modifying SQL statement (optionally
     * followed by read-only statements). Postgres rolls back a failed auto-committed statement as a whole,
     * so a transient failure leaves nothing behind and the retry is as safe as for a full transaction.
     */
    private <R> R inAutoCommitRetrying(DataSource ds, boolean allowDuringDrain, SqlWork<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (isFenced() || closed.get() || (!allowDuringDrain && draining.get())) {
                throw new VardeException("Aborted DB retry because node is fenced or closing");
            }
            try {
                return inAutoCommit(ds, work);
            } catch (VardeException e) {
                if (attempt >= 4 || !TransientSql.isTransient(e) || isFenced() || closed.get()
                    || (!allowDuringDrain && draining.get())) {
                    throw e;
                }
                log.debug("Transient DB error on attempt {}, backing off {}ms: {}", attempt, backoffMs, e.getMessage());
                sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 500L);
            }
        }
    }

    private void inTransactionVoidRetrying(DataSource ds, boolean allowDuringDrain, SqlAction action) {
        inTransactionRetrying(ds, allowDuringDrain, conn -> {
            action.run(conn);
            return Boolean.TRUE;
        });
    }

    private void inTransactionVoid(DataSource ds, SqlAction action) {
        inTransaction(ds, conn -> {
            action.run(conn);
            return Boolean.TRUE;
        });
    }

    private <R> R inTransaction(DataSource ds, SqlWork<R> work) {
        boolean acquired = false;
        try {
            dbInFlight.acquire();
            acquired = true;
            return inTransactionDirect(ds, work);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for DB slot", e);
        } finally {
            if (acquired) {
                dbInFlight.release();
            }
        }
    }

    private <R> R inAutoCommit(DataSource ds, SqlWork<R> work) {
        boolean acquired = false;
        try {
            dbInFlight.acquire();
            acquired = true;
            return inAutoCommitDirect(ds, work);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new VardeException("Interrupted waiting for DB slot", e);
        } finally {
            if (acquired) {
                dbInFlight.release();
            }
        }
    }

    /**
     * Runs {@code work} with {@code autoCommit = true}: every statement commits on its own, with no
     * separate {@code BEGIN}/{@code COMMIT} round trip. Only for work whose statements are each atomic and
     * safe to commit independently (the single-statement heartbeat, the fenced housekeeping phases, FIFO
     * claim and E1 completeAndClaim, single-statement pushes).
     */
    private <R> R inAutoCommitDirect(DataSource ds, SqlWork<R> work) {
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (!prevAuto) {
                conn.setAutoCommit(true);
            }
            try {
                return work.run(conn);
            } finally {
                if (!prevAuto && !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(false);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Database statement failed: " + e.getMessage(), e);
        }
    }

    /**
     * C1 fix: catches {@link Throwable} (not just {@link SQLException}) so any {@link RuntimeException}
     * from a {@link CommitHook}, decoder, or observer rolls back cleanly BEFORE restoring autoCommit.
     */
    private <R> R inTransactionDirect(DataSource ds, SqlWork<R> work) {
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            boolean committed = false;
            try {
                R result = work.run(conn);
                conn.commit();
                committed = true;
                return result;
            } catch (Throwable t) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    t.addSuppressed(suppressed);
                }
                if (t instanceof SQLException sql) {
                    throw new VardeException("Database transaction failed: " + sql.getMessage(), sql);
                }
                throw t;
            } finally {
                if (committed || !conn.isClosed()) {
                    try {
                        conn.setAutoCommit(prevAuto);
                    } catch (SQLException ignored) {
                        // Connection may already be broken
                    }
                }
            }
        } catch (SQLException e) {
            throw new VardeException("Database transaction failed: " + e.getMessage(), e);
        }
    }

    private Map<String, String> safeCaptureSystemMeta(String topic) {
        try {
            return observer.captureSystemMeta(topic);
        } catch (RuntimeException e) {
            log.debug("Observer captureSystemMeta failed for topic {}: {}", topic, e.getMessage());
            return Map.of();
        }
    }

    private void safeObserve(Runnable action) {
        try {
            action.run();
        } catch (Throwable t) {
            if (isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer callback failed: {}", t.getMessage());
        }
    }

    private VardeObserver.Scope safeOpenScope(ActiveTaskHandle<?> handle) {
        try {
            return observer.openExecutionScope(handle, handle.systemMeta());
        } catch (Throwable t) {
            if (isFatalError(t)) {
                throw (Error) t;
            }
            log.debug("Observer openExecutionScope failed: {}", t.getMessage());
            return VardeObserver.Scope.NOOP;
        }
    }

    /** M-11: StackOverflowError is recoverable per-task; OOM/InternalError remain fatal. */
    private static boolean isFatalError(Throwable t) {
        return t instanceof VirtualMachineError && !(t instanceof StackOverflowError);
    }

    @FunctionalInterface
    private interface SqlWork<R> {
        R run(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    private interface SqlAction {
        void run(Connection conn) throws SQLException;
    }

    private record PushOutcome(
        TopicRef<?> topicRef,
        short topicId,
        List<? extends TaskDraft<?>> drafts,
        List<PushResult> results,
        boolean hasReady,
        boolean hasScheduled
    ) {
        String topicName() {
            return topicRef.name();
        }
    }

    // -----------------------------------------------------------------------
    // Virtual-thread topic worker (zero DB connection held during handler!)
    // -----------------------------------------------------------------------
    private final class TopicWorker<T> {
        private final short topicId;
        private final TopicRef<T> topicRef;
        private final TopicOptions options;
        private final @Nullable TaskHandler<T> singleHandler;
        private final @Nullable BatchHandler<T> batchHandler;
        private final PayloadCodec<T> codec;
        private final List<ClaimGate> claimGates;
        private final AtomicReferenceArray<@Nullable Instant> slotDeferredUntil;
        private final java.util.concurrent.ThreadFactory handlerThreads;
        private final AtomicInteger shardCursor = new AtomicInteger();
        private final AtomicInteger inFlight = new AtomicInteger();
        // Slots between the topic-hold check and the inFlight increment (claiming, gating, releasing prefetch).
        // Incremented BEFORE the hold check so a test hold installer that sees zero here and in inFlight
        // knows every slot will observe the hold before its next claim.
        private final AtomicInteger claimWindow = new AtomicInteger();
        private final AtomicLong totalClaims = new AtomicLong();
        private final ReentrantLock wakeLock = new ReentrantLock();
        private final Condition wakeCond = wakeLock.newCondition();
        private final Condition gateWakeCond = wakeLock.newCondition();
        private final AtomicLong wakeEpoch = new AtomicLong();
        private final AtomicLong gateWakeEpoch = new AtomicLong();
        // Guarded by wakeLock for mutations; AtomicInteger lets the busy hot path check for zero idle slots lock-free.
        private final AtomicInteger idleWaiters = new AtomicInteger();
        private boolean idlePollerAssigned;
        private int wakePermits;

        TopicWorker(
            short topicId,
            TopicRef<T> topicRef,
            TopicOptions options,
            @Nullable TaskHandler<T> singleHandler,
            @Nullable BatchHandler<T> batchHandler,
            PayloadCodec<T> codec,
            List<ClaimGate> claimGates
        ) {
            this.topicId = topicId;
            this.topicRef = topicRef;
            this.options = options;
            this.singleHandler = singleHandler;
            this.batchHandler = batchHandler;
            this.codec = codec;
            this.claimGates = claimGates;
            int slotCount = batchHandler != null
                ? options.concurrency()
                : (options.concurrency() + options.batchSize() - 1) / options.batchSize();
            this.slotDeferredUntil = new AtomicReferenceArray<>(slotCount);
            this.handlerThreads = Thread.ofVirtual().name("varde-" + topicRef.name() + "-task-", 0).factory();
        }

        void start() {
            ExecutorService exec = Objects.requireNonNull(workerExecutor);
            if (batchHandler != null) {
                // Batch handlers: concurrency = batch invocations at once, each with up to batchSize tasks
                for (int i = 0; i < options.concurrency(); i++) {
                    final int slot = i;
                    var _ = exec.submit(() -> workerLoop(slot, options.batchSize()));
                }
                return;
            }
            // Single-task handlers: concurrency = handlers running at once. Each loop claims up to
            // batchSize tasks and runs them in parallel, so we need ceil(concurrency / batchSize) loops,
            // the last one claiming only the remainder.
            int remaining = options.concurrency();
            for (int i = 0; remaining > 0; i++) {
                final int slot = i;
                final int claimLimit = Math.min(options.batchSize(), remaining);
                var _ = exec.submit(() -> workerLoop(slot, claimLimit));
                remaining -= claimLimit;
            }
        }

        String topicName() {
            return topicRef.name();
        }

        int inFlightCount() {
            return inFlight.get();
        }

        /** Executing/committing batches plus slots that passed (or are about to pass) the topic-hold check. */
        int busyCount() {
            return inFlight.get() + claimWindow.get();
        }

        private boolean leaveClaimWindow() {
            claimWindow.decrementAndGet();
            return false;
        }

        long totalClaimsCount() {
            return totalClaims.get();
        }

        /** Wakes a single idle slot when new work may be available (cascades if a full batch is claimed). */
        void wake() {
            wakeEpoch.incrementAndGet();
            wakeLock.lock();
            try {
                int waiters = idleWaiters.get();
                if (waiters > 0 && wakePermits < waiters) {
                    wakePermits++;
                    wakeCond.signal();
                }
            } finally {
                wakeLock.unlock();
            }
        }

        /** Wakes every parked slot (used for shutdown/drain, fencing, hold toggles, and explicit test hooks). */
        void wakeAll() {
            wakeEpoch.incrementAndGet();
            wakeLock.lock();
            try {
                wakePermits = idleWaiters.get();
                wakeCond.signalAll();
                gateWakeCond.signalAll();
            } finally {
                wakeLock.unlock();
            }
        }

        void wakeForGate() {
            wakeEpoch.incrementAndGet();
            gateWakeEpoch.incrementAndGet();
            wakeLock.lock();
            try {
                wakePermits = idleWaiters.get();
                wakeCond.signalAll();
                gateWakeCond.signalAll();
            } finally {
                wakeLock.unlock();
            }
        }

        private void wakeOneIdleIfAvailable() {
            if (idleWaiters.get() == 0) {
                return;
            }
            wakeLock.lock();
            try {
                int waiters = idleWaiters.get();
                if (waiters > 0 && wakePermits < waiters) {
                    wakePermits++;
                    wakeCond.signal();
                }
            } finally {
                wakeLock.unlock();
            }
        }

        Optional<Instant> claimGateDeferredUntil() {
            if (claimGates.isEmpty() || inFlight.get() > 0) {
                return Optional.empty();
            }
            Instant now = engineNow();
            Instant earliest = null;
            for (int i = 0; i < slotDeferredUntil.length(); i++) {
                Instant until = slotDeferredUntil.get(i);
                if (until == null || !until.isAfter(now)) {
                    return Optional.empty();
                }
                if (earliest == null || until.isBefore(earliest)) {
                    earliest = until;
                }
            }
            return Optional.ofNullable(earliest);
        }
        private void trackClaimed(List<PostgresProtocol.ClaimedRow> rows) {
            for (PostgresProtocol.ClaimedRow row : rows) {
                claimedInFlight.add(row.taskId());
                orphanCandidates.remove(row.taskId());
            }
        }

        private void untrackClaimed(List<PostgresProtocol.ClaimedRow> rows) {
            for (PostgresProtocol.ClaimedRow row : rows) {
                claimedInFlight.remove(row.taskId());
            }
        }

        private void releasePrefetchedOnDrain(List<PostgresProtocol.ClaimedRow> prefetched) {
            if (prefetched.isEmpty()) {
                return;
            }
            try {
                if (!isFenced() && !closed.get()) {
                    Map<Long, Decision> decisions = new LinkedHashMap<>(prefetched.size());
                    Decision retry = Decision.retryUncounted(Duration.ZERO, new VardeException("Worker draining before execution"));
                    for (PostgresProtocol.ClaimedRow row : prefetched) {
                        decisions.put(row.taskId(), retry);
                    }
                    // claimLimit 0: never complete-and-claim while releasing
                    commitDecisionsWithFallback(prefetched, List.of(), decisions, 0, Map.of(), Map.of());
                }
            } catch (RuntimeException e) {
                log.debug("Failed to release {} prefetched row(s) on drain for topic {}: {}",
                    prefetched.size(), topicRef.name(), e.getMessage());
            } finally {
                untrackClaimed(prefetched);
            }
        }

        private void workerLoop(int slot, int claimLimit) {
            Thread.currentThread().setName("varde-" + topicRef.name() + "-" + slot);
            List<PostgresProtocol.ClaimedRow> prefetched = List.of();
            try {
                while (!draining.get() && !closed.get() && !isFenced()) {
                    boolean inClaimWindow = false;
                    try {
                        // Read the wake epochs BEFORE claiming: a push or gate wake arriving while
                        // claiming or evaluating gates must still cut the following wait short.
                        long wakeSeen = wakeEpoch.get();
                        long gateWakeSeen = gateWakeEpoch.get();
                        claimWindow.incrementAndGet();
                        inClaimWindow = true;
                        if (isTopicHeld(topicRef.name())) {
                            slotDeferredUntil.set(slot, null);
                            if (!prefetched.isEmpty()) {
                                releasePrefetchedOnDrain(prefetched);
                                prefetched = List.of();
                            }
                            inClaimWindow = leaveClaimWindow();
                            awaitWake(wakeSeen, options.pollInterval().toMillis());
                            continue;
                        }
                        List<PostgresProtocol.ClaimedRow> rows;
                        if (!prefetched.isEmpty()) {
                            slotDeferredUntil.set(slot, null);
                            rows = prefetched;
                            prefetched = List.of();
                        } else if (claimGates.isEmpty()) {
                            rows = claimBatch(claimLimit);
                            trackClaimed(rows);
                        } else {
                            int gateCount = claimGates.size();
                            int[] granted = new int[gateCount];
                            int acquiredCount = 0;
                            int effectiveLimit = claimLimit;
                            Duration deferDelay = null;
                            try {
                                for (int i = 0; i < gateCount; i++) {
                                    ClaimGate.ClaimPermit permit = Objects.requireNonNull(
                                        claimGates.get(i).beforeClaim(effectiveLimit),
                                        "ClaimGate.beforeClaim returned null"
                                    );
                                    switch (permit) {
                                        case ClaimGate.ClaimPermit.Allow a -> {
                                            int clamped = Math.min(a.maxTasks(), effectiveLimit);
                                            granted[i] = clamped;
                                            acquiredCount = i + 1;
                                            effectiveLimit = clamped;
                                        }
                                        case ClaimGate.ClaimPermit.Defer d -> deferDelay = d.delay();
                                    }
                                    if (deferDelay != null) {
                                        break;
                                    }
                                }
                            } catch (Throwable t) {
                                unwindGates(granted, acquiredCount, 0);
                                throw t;
                            }

                            if (deferDelay != null) {
                                unwindGates(granted, acquiredCount, 0);
                                inClaimWindow = leaveClaimWindow();
                                if (deferDelay.isZero()) {
                                    slotDeferredUntil.set(slot, null);
                                    awaitGateWakeNanos(gateWakeSeen, TimeUnit.MILLISECONDS.toNanos(1L));
                                } else {
                                    Duration clamped = clampDelay(deferDelay);
                                    slotDeferredUntil.set(slot, engineNow().plus(clamped));
                                    Duration sleepDur = clamped.compareTo(MAX_GATE_SLEEP) > 0 ? MAX_GATE_SLEEP : clamped;
                                    awaitGateWakeNanos(gateWakeSeen, sleepDur.toNanos());
                                }
                                continue;
                            }

                            slotDeferredUntil.set(slot, null);
                            final int limitToClaim = effectiveLimit;
                            int claimed = 0;
                            try {
                                rows = claimBatch(limitToClaim);
                                claimed = rows.size();
                                trackClaimed(rows);
                            } finally {
                                unwindGates(granted, acquiredCount, claimed);
                            }
                        }

                        if (rows.isEmpty()) {
                            inClaimWindow = leaveClaimWindow();
                            awaitIdle(wakeSeen, idlePollMillis());
                            continue;
                        }

                        // A full batch hints that more work may be waiting; wake one idle sibling to cascade.
                        if (rows.size() >= claimLimit) {
                            wakeOneIdleIfAvailable();
                        }

                        totalClaims.addAndGet(rows.size());
                        inFlight.incrementAndGet();
                        inClaimWindow = leaveClaimWindow();
                        // Read before the batch commits: a push landing after E1's claim snapshot bumps the
                        // epoch past this value, so idling on a drained E1 below can never miss it.
                        long preCommitWake = wakeEpoch.get();
                        NextBatch next;
                        try {
                            next = executeAndFinish(rows, claimLimit);
                        } finally {
                            inFlight.decrementAndGet();
                        }
                        prefetched = next.rows();
                        if (next.drained() && !draining.get() && !closed.get() && !isFenced()) {
                            // E1 already claimed and found the queue empty: idle instead of claiming again
                            awaitIdle(preCommitWake, idlePollMillis());
                        }
                    } catch (Throwable t) {
                        if (inClaimWindow) {
                            inClaimWindow = leaveClaimWindow();
                        }
                        if (isFatalError(t)) {
                            throw (Error) t;
                        }
                        if (draining.get() || closed.get() || isFenced()) {
                            return;
                        }
                        log.warn("Worker loop error on topic {}: {}", topicRef.name(), t.getMessage());
                        sleepQuietly(Math.min(options.pollInterval().toMillis(), 500L));
                    }
                }
            } finally {
                slotDeferredUntil.set(slot, null);
                if (!prefetched.isEmpty()) {
                    releasePrefetchedOnDrain(prefetched);
                }
            }
        }

        /**
         * Claims up to {@code limit} tasks. FIFO claims are one atomic statement and run auto-committed (no
         * separate COMMIT round trip); SINGULAR claims hold transaction-scoped shard locks across two
         * statements and run in an explicit transaction, as does a FIFO claim that discovers a SINGULAR topic.
         */
        private List<PostgresProtocol.ClaimedRow> claimBatch(int limit) {
            if (protocol.isFifoHint(topicId)) {
                Optional<List<PostgresProtocol.ClaimedRow>> fifo = inAutoCommitRetrying(dataSource, false, conn ->
                    Optional.ofNullable(protocol.claimFifoSingleStatement(conn, topicId, nodeId.get(), limit)));
                if (fifo.isPresent()) {
                    return fifo.get();
                }
            }
            int shard = shardCursor.getAndIncrement() & 63;
            return inTransactionRetrying(
                dataSource,
                false,
                conn -> protocol.claim(conn, topicId, nodeId.get(), limit, shard)
            );
        }

        private void unwindGates(int[] granted, int acquiredCount, int claimed) {
            for (int i = acquiredCount - 1; i >= 0; i--) {
                try {
                    claimGates.get(i).afterClaim(granted[i], claimed);
                } catch (Throwable t) {
                    if (isFatalError(t)) {
                        throw (Error) t;
                    }
                    log.warn("ClaimGate.afterClaim failed on topic {}: {}", topicRef.name(), t.getMessage());
                }
            }
        }

        private NextBatch executeAndFinish(List<PostgresProtocol.ClaimedRow> rows, int claimLimit) {
            try {
                Map<Long, TaskEvent.Run> runs = emitClaimed(rows);
                BatchDeadline batchDeadline = new BatchDeadline(options.batchDeadline(), InstantSource.system());
                boolean interruptOnCancel = singleHandler != null || rows.size() == 1;
                List<ActiveTaskHandle<T>> handles = new ArrayList<>(rows.size());
                List<Task<T>> publicTasks = new ArrayList<>(rows.size());
                Map<Long, Decision> decodeFailures = new LinkedHashMap<>();

                for (PostgresProtocol.ClaimedRow row : rows) {
                    try {
                        T payload = row.payload() != null ? codec.decode(row.payload()) : null;
                        ActiveTaskHandle<T> handle = new ActiveTaskHandle<>(
                            row, topicRef.name(), payload, batchDeadline, interruptOnCancel);
                        handles.add(handle);
                        publicTasks.add(handle);
                        activeTasks.put(row.taskId(), handle);
                    } catch (Throwable t) {
                        if (isFatalError(t)) {
                            throw (Error) t;
                        }
                        decodeFailures.put(row.taskId(), Decision.deadLetter(t));
                    }
                }

                Map<Long, Decision> decisions = new LinkedHashMap<>(decodeFailures);
                Map<Long, Duration> durations = new LinkedHashMap<>(rows.size());
                Error fatal = null;

                if (!publicTasks.isEmpty()) {
                    DeadlineGuard deadlineGuard = armDeadline(batchDeadline, handles);
                    try {
                        if (singleHandler != null) {
                            if (handles.size() == 1) {
                                fatal = runOne(singleHandler, handles.getFirst(), batchDeadline, decisions, durations);
                            } else {
                                // Run the claimed batch in parallel, one virtual thread per task. close() waits for
                                // all of them; if this worker is interrupted (shutdown past the drain timeout) it
                                // interrupts the handlers and still waits for them to return.
                                Map<Long, Decision> parallelDecisions = new ConcurrentHashMap<>();
                                Map<Long, Duration> parallelDurations = new ConcurrentHashMap<>();
                                AtomicReference<@Nullable Error> parallelFatal = new AtomicReference<>();
                                TaskHandler<T> handler = singleHandler;
                                try (ExecutorService batchExec = Executors.newThreadPerTaskExecutor(handlerThreads)) {
                                    for (ActiveTaskHandle<T> handle : handles) {
                                        batchExec.execute(() -> {
                                            Error e = runOne(handler, handle, batchDeadline, parallelDecisions, parallelDurations);
                                            if (e != null) {
                                                parallelFatal.compareAndSet(null, e);
                                            }
                                        });
                                    }
                                }
                                decisions.putAll(parallelDecisions);
                                durations.putAll(parallelDurations);
                                fatal = parallelFatal.get();
                            }
                        } else if (batchHandler != null) {
                            long t0 = System.nanoTime();
                            Thread current = Thread.currentThread();
                            for (ActiveTaskHandle<T> h : handles) {
                                h.attachThread(current);
                            }
                            VardeObserver.Scope scope = handles.size() == 1
                                ? safeOpenScope(handles.getFirst())
                                : VardeObserver.Scope.NOOP;
                            try (scope) {
                                Map<Long, Decision> returned = batchHandler.handle(Collections.unmodifiableList(publicTasks));
                                for (ActiveTaskHandle<T> h : handles) {
                                    Decision d = returned.get(h.id());
                                    if (d instanceof Decision.Retry r && r.cause() instanceof InterruptedException) {
                                        if (h.isCancelRequested()) {
                                            d = Decision.cancelled();
                                        } else if (batchDeadline.isPassed()) {
                                            d = classifyFailure(new VardeException(batchDeadline.exceededMessage(), r.cause()));
                                        }
                                    }
                                    decisions.put(h.id(), d != null ? d : Decision.success());
                                }
                            } catch (Throwable t) {
                                boolean deadlineHit = batchDeadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted());
                                for (ActiveTaskHandle<T> h : handles) {
                                    Decision d;
                                    if (h.isCancelRequested() && (t instanceof InterruptedException || current.isInterrupted())) {
                                        d = Decision.cancelled();
                                    } else if (deadlineHit) {
                                        d = classifyFailure(new VardeException(batchDeadline.exceededMessage(), t));
                                    } else {
                                        d = classifyFailure(t);
                                    }
                                    decisions.putIfAbsent(h.id(), d);
                                }
                                if (isFatalError(t)) {
                                    fatal = (Error) t;
                                }
                            } finally {
                                for (ActiveTaskHandle<T> h : handles) {
                                    h.detachThread();
                                }
                                Duration batchDur = Duration.ofNanos(System.nanoTime() - t0);
                                for (ActiveTaskHandle<T> h : handles) {
                                    durations.put(h.id(), batchDur);
                                }
                            }
                        }
                    } finally {
                        deadlineGuard.close();
                        for (ActiveTaskHandle<T> h : handles) {
                            activeTasks.remove(h.id());
                        }
                        if (!draining.get() && !closed.get()) {
                            // Clear any deadline/cancel interrupt before committing decisions to Postgres
                            Thread.interrupted();
                        }
                    }
                }

                // H-A: Any task without an explicit decision (e.g., skipped after a fatal sibling error) MUST retry, never succeed!
                if (fatal != null) {
                    Decision abortRetry = Decision.retryUncounted(Duration.ZERO, new VardeException("Aborted due to fatal error on sibling task"));
                    for (PostgresProtocol.ClaimedRow row : rows) {
                        decisions.putIfAbsent(row.taskId(), abortRetry);
                    }
                }

                // If fenced while executing, drop immediately — do NOT hammer an unreachable DB
                if (isFenced() || closed.get()) {
                    if (fatal != null) {
                        throw fatal;
                    }
                    return NextBatch.NONE;
                }

                // Apply RetryPolicy exception classification to default counted retries (e.g. from Pipeline steps)
                for (PostgresProtocol.ClaimedRow row : rows) {
                    Decision raw = decisions.get(row.taskId());
                    if (raw != null) {
                        decisions.put(row.taskId(), classifyDecision(raw));
                    }
                }

                NextBatch next = commitDecisionsWithFallback(rows, handles, decisions, claimLimit, runs, durations);
                if (fatal != null) {
                    if (!next.rows().isEmpty()) {
                        releasePrefetchedOnDrain(next.rows());
                    }
                    throw fatal;
                }
                return next;
            } finally {
                // M-10: Keep claimed rows tracked until AFTER DB commit returns so orphan reconciliation never races slow commits
                untrackClaimed(rows);
            }
        }

        private Decision classifyFailure(Throwable cause) {
            return switch (options.retryPolicy().classify(cause)) {
                case DEAD_LETTER -> Decision.deadLetter(cause);
                case NOT_COUNTED -> Decision.retryUncounted(cause);
                case COUNTED -> Decision.retry(cause);
            };
        }

        private Decision classifyDecision(Decision decision) {
            if (decision instanceof Decision.Retry r && r.counted() && r.retryAfter() == null) {
                return classifyFailure(r.cause());
            }
            return decision;
        }

        private DeadlineGuard armDeadline(BatchDeadline deadline, List<ActiveTaskHandle<T>> handles) {
            ScheduledExecutorService sched = deadlineScheduler;
            if (sched == null || sched.isShutdown()) {
                return DeadlineGuard.NOOP;
            }
            return new DeadlineGuard(sched, deadline, handles);
        }

        /**
         * Runs one task's handler on the current thread, recording its decision and duration.
         * H2 & M-11: catches Throwable (AssertionError, StackOverflowError, ...) so the worker survives;
         * returns the error only if it is fatal.
         */
        private @Nullable Error runOne(
            TaskHandler<T> handler,
            ActiveTaskHandle<T> handle,
            BatchDeadline batchDeadline,
            Map<Long, Decision> decisions,
            Map<Long, Duration> durations
        ) {
            long t0 = System.nanoTime();
            Thread current = Thread.currentThread();
            handle.attachThread(current);
            try (VardeObserver.Scope _ = safeOpenScope(handle)) {
                Decision d = Objects.requireNonNull(handler.handle(handle), "handler returned null Decision");
                decisions.put(handle.id(), d);
                return null;
            } catch (Throwable t) {
                Decision decision;
                if (handle.isCancelRequested() && (t instanceof InterruptedException || current.isInterrupted())) {
                    decision = Decision.cancelled();
                } else if (batchDeadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted())) {
                    decision = classifyFailure(new VardeException(batchDeadline.exceededMessage(), t));
                } else {
                    decision = classifyFailure(t);
                }
                decisions.put(handle.id(), decision);
                return isFatalError(t) ? (Error) t : null;
            } finally {
                handle.detachThread();
                durations.put(handle.id(), Duration.ofNanos(System.nanoTime() - t0));
            }
        }

        /**
         * Commits the batch's decisions, falling back to per-task commits when the batch fails, and
         * reports one {@link TaskEvent.Outcome} per row that has an entry in {@code runs} once its
         * commit has resolved (the decided outcome if it committed, {@link TaskEvent.LostClaim} if not).
         */
        private NextBatch commitDecisionsWithFallback(
            List<PostgresProtocol.ClaimedRow> rows,
            List<ActiveTaskHandle<T>> handles,
            Map<Long, Decision> decisions,
            int claimLimit,
            Map<Long, TaskEvent.Run> runs,
            Map<Long, Duration> durations
        ) {
            long commitStart = System.nanoTime();
            try {
                CommitResult result = commitDecisions(rows, handles, decisions, claimLimit);
                emitOutcomes(rows, decisions, runs, durations, sinceNanos(commitStart), result);
                return result.next();
            } catch (RuntimeException e) {
                if (rows.size() <= 1 || isFenced() || closed.get()) {
                    emitLost(rows, decisions, runs, durations, sinceNanos(commitStart), e);
                    throw e;
                }
                // H1: Isolate per-task commits so one fenced task or bad CommitHook never strands healthy siblings!
                log.warn("Batch commit failed on topic {} ({}); retrying {} tasks individually",
                    topicRef.name(), e.getMessage(), rows.size());
                Map<Long, ActiveTaskHandle<T>> handleById = new LinkedHashMap<>(handles.size());
                for (ActiveTaskHandle<T> h : handles) {
                    handleById.put(h.id(), h);
                }
                for (int i = 0; i < rows.size(); i++) {
                    PostgresProtocol.ClaimedRow row = rows.get(i);
                    if (isFenced() || closed.get()) {
                        emitLost(rows.subList(i, rows.size()), decisions, runs, durations, Duration.ZERO,
                            new VardeException("Engine fenced or closed before the decision was committed", e));
                        break;
                    }
                    ActiveTaskHandle<T> h = handleById.get(row.taskId());
                    List<ActiveTaskHandle<T>> singleHandle = h != null ? List.of(h) : List.of();
                    long singleStart = System.nanoTime();
                    try {
                        CommitResult single = commitDecisions(List.of(row), singleHandle, decisions, 0);
                        emitOutcomes(List.of(row), decisions, runs, durations, sinceNanos(singleStart), single);
                    } catch (RuntimeException singleErr) {
                        log.warn("Failed to commit task {} on topic {}: {}",
                            row.taskId(), topicRef.name(), singleErr.getMessage());
                        emitLost(List.of(row), decisions, runs, durations, sinceNanos(singleStart), singleErr);
                    }
                }
                return NextBatch.NONE;
            }
        }

        /**
         * Commits the batch's decisions in one transaction. When the whole (possibly partial) batch
         * succeeded and {@code claimLimit > 0}, completes it and claims the next batch in one round trip (E1);
         * for FIFO topics that round trip is a single auto-committed statement with no separate COMMIT.
         */
        private CommitResult commitDecisions(
            List<PostgresProtocol.ClaimedRow> rows,
            List<ActiveTaskHandle<T>> handles,
            Map<Long, Decision> decisions,
            int claimLimit
        ) {
            List<PostgresProtocol.ClaimedRow> succeeded = new ArrayList<>();
            List<ActiveTaskHandle<T>> succeededHandles = new ArrayList<>();
            List<PostgresProtocol.ClaimedRow> cancelled = new ArrayList<>();
            List<FilteredItem> filtered = new ArrayList<>();
            boolean hasHooks = false;
            boolean hasStagedPushes = false;
            List<FailedItem> failed = new ArrayList<>();
            List<LaterItem> later = new ArrayList<>();

            Map<Long, ActiveTaskHandle<T>> handleById = new LinkedHashMap<>(handles.size());
            for (ActiveTaskHandle<T> h : handles) {
                handleById.put(h.id(), h);
            }

            Decision missingFallback = Decision.retryUncounted(Duration.ZERO, new VardeException("Missing handler decision"));
            for (PostgresProtocol.ClaimedRow row : rows) {
                Decision d = decisions.getOrDefault(row.taskId(), missingFallback);
                switch (d) {
                    case Decision.Success _ -> {
                        succeeded.add(row);
                        ActiveTaskHandle<T> h = handleById.get(row.taskId());
                        if (h != null) {
                            succeededHandles.add(h);
                            if (!h.commitHooks().isEmpty()) {
                                hasHooks = true;
                            }
                            if (!h.stagedPushes().isEmpty() || !h.stagedBatches().isEmpty()) {
                                hasStagedPushes = true;
                            }
                        }
                    }
                    case Decision.Cancelled _ -> cancelled.add(row);
                    case Decision.Filtered f -> filtered.add(new FilteredItem(row.taskId(), row.claimToken(), formatReason(f.reason())));
                    case Decision.Retry r -> failed.add(new FailedItem(
                        row.taskId(),
                        row.claimToken(),
                        (short) (r.counted() ? 0 : 1),
                        formatError(r.cause()),
                        r.retryAfter() != null ? clampDelay(r.retryAfter()).toMillis() : null
                    ));
                    case Decision.DeadLetter dl -> failed.add(new FailedItem(
                        row.taskId(),
                        row.claimToken(),
                        (short) 2,
                        formatError(dl.cause()),
                        null
                    ));
                    case Decision.Later l -> later.add(new LaterItem(row.taskId(), row.claimToken(), clampDelay(l.delay())));
                }
            }

            // E1 fast path: all-succeeded batch (full or partial) with no commit hooks, staged pushes, or claim
            // gates -> complete_and_claim in 1 RT, skipping the separate claim transaction and connection checkout.
            if (claimLimit > 0
                && !rows.isEmpty()
                && claimGates.isEmpty()
                && succeeded.size() == rows.size()
                && !hasHooks
                && !hasStagedPushes
                && testLoseCommit.get() == null
                && !isTopicHeld(topicRef.name())
                && !draining.get()
                && !closed.get()
                && !isFenced()) {
                long[] ids = new long[succeeded.size()];
                int[] claims = new int[succeeded.size()];
                for (int i = 0; i < succeeded.size(); i++) {
                    ids[i] = succeeded.get(i).taskId();
                    claims[i] = succeeded.get(i).claimToken();
                }
                try {
                    if (protocol.isFifoHint(topicId)) {
                        // One atomic statement (zero writes when fenced): auto-commit, no COMMIT round trip
                        Optional<List<PostgresProtocol.ClaimedRow>> next = inAutoCommitRetrying(dataSource, false, conn ->
                            Optional.ofNullable(protocol.completeAndClaimFifoSingleStatement(
                                conn, nodeId.get(), ids, claims, topicId, claimLimit)));
                        if (next.isEmpty()) {
                            // Completed, but the topic is SINGULAR: the worker loop claims in a transaction
                            return CommitResult.committed(NextBatch.NONE, Map.of());
                        }
                        List<PostgresProtocol.ClaimedRow> prefetchedRows = next.get();
                        trackClaimed(prefetchedRows);
                        return CommitResult.committed(new NextBatch(prefetchedRows, prefetchedRows.isEmpty()), Map.of());
                    }
                    int nextShard = shardCursor.getAndIncrement() & 63;
                    List<PostgresProtocol.ClaimedRow> prefetchedRows = inTransactionRetrying(dataSource, false, conn ->
                        protocol.completeAndClaim(conn, nodeId.get(), ids, claims, topicId, claimLimit, nextShard));
                    trackClaimed(prefetchedRows);
                    return CommitResult.committed(new NextBatch(prefetchedRows, prefetchedRows.isEmpty()), Map.of());
                } catch (VardeException e) {
                    if (isFencedSqlError(e)) {
                        log.warn("Completion fenced on topic {} — complete_and_claim made no changes", topicRef.name());
                    }
                    throw e;
                }
            }

            // Snapshot each handle's handler-staged push count so pushes staged inside CommitHooks are
            // committed in the same tx and cleanly discarded if the tx retries or falls back per-task.
            StagedMark[] baseStagedCounts = new StagedMark[succeededHandles.size()];
            for (int i = 0; i < succeededHandles.size(); i++) {
                baseStagedCounts[i] = succeededHandles.get(i).stagedMark();
            }

            // General atomic completion transaction (allowed during graceful drain H3!)
            List<PushOutcome> committedPushes = new ArrayList<>();
            Map<Long, PostgresProtocol.FailOutcome> failOutcomes = new HashMap<>();
            boolean txCommitted = false;
            try {
                inTransactionVoidRetrying(dataSource, true, conn -> {
                    committedPushes.clear();
                    failOutcomes.clear();
                    for (int i = 0; i < succeededHandles.size(); i++) {
                        succeededHandles.get(i).truncateStaged(baseStagedCounts[i]);
                    }
                    if (!succeeded.isEmpty()) {
                        long[] ids = new long[succeeded.size()];
                        int[] claims = new int[succeeded.size()];
                        for (int i = 0; i < succeeded.size(); i++) {
                            ids[i] = succeeded.get(i).taskId();
                            claims[i] = succeeded.get(i).claimToken();
                        }
                        int completed = protocol.completeBatch(conn, nodeId.get(), ids, claims);
                        if (completed < succeeded.size()) {
                            throw new SQLException("Fenced completion on topic " + topicRef.name(), PostgresProtocol.SQLSTATE_FENCED);
                        }
                        for (ActiveTaskHandle<T> h : succeededHandles) {
                            for (CommitHook hook : h.commitHooks()) {
                                hook.onCommit(conn);
                            }
                        }
                        pushStagedBatched(conn, succeededHandles, committedPushes);
                        pushStagedBatches(conn, succeededHandles, committedPushes);
                    }

                    if (!cancelled.isEmpty()) {
                        long[] ids = new long[cancelled.size()];
                        int[] claims = new int[cancelled.size()];
                        for (int i = 0; i < cancelled.size(); i++) {
                            ids[i] = cancelled.get(i).taskId();
                            claims[i] = cancelled.get(i).claimToken();
                        }
                        protocol.cancelActiveBatch(conn, nodeId.get(), ids, claims);
                    }

                    if (!filtered.isEmpty()) {
                        int n = filtered.size();
                        long[] ids = new long[n];
                        int[] claims = new int[n];
                        String[] reasons = new String[n];
                        for (int i = 0; i < n; i++) {
                            FilteredItem f = filtered.get(i);
                            ids[i] = f.taskId();
                            claims[i] = f.claimToken();
                            reasons[i] = f.reason();
                        }
                        protocol.filterBatch(conn, nodeId.get(), ids, claims, reasons);
                    }

                    if (!failed.isEmpty()) {
                        int n = failed.size();
                        long[] ids = new long[n];
                        int[] claims = new int[n];
                        short[] kinds = new short[n];
                        String[] errs = new String[n];
                        @Nullable Long[] retryMs = new @Nullable Long[n];
                        for (int i = 0; i < n; i++) {
                            FailedItem f = failed.get(i);
                            ids[i] = f.taskId();
                            claims[i] = f.claimToken();
                            kinds[i] = f.kind();
                            errs[i] = f.error();
                            retryMs[i] = f.retryInMs();
                        }
                        for (PostgresProtocol.FailOutcome fo
                                : protocol.failBatchDetailed(conn, nodeId.get(), ids, claims, kinds, errs, retryMs)) {
                            failOutcomes.put(fo.taskId(), fo);
                        }
                    }

                    if (!later.isEmpty()) {
                        int n = later.size();
                        long[] ids = new long[n];
                        int[] claims = new int[n];
                        long[] delayMicros = new long[n];
                        for (int i = 0; i < n; i++) {
                            LaterItem l = later.get(i);
                            ids[i] = l.taskId();
                            claims[i] = l.claimToken();
                            delayMicros[i] = durationToMicros(l.delay());
                        }
                        // run_at = DB now + delay, computed in the UPDATE itself (no SELECT now() round trip)
                        protocol.laterBatch(conn, nodeId.get(), ids, claims, delayMicros);
                    }

                    BiPredicate<String, List<Long>> lose = testLoseCommit.get();
                    if (lose != null) {
                        List<Long> batchIds = new ArrayList<>(rows.size());
                        for (PostgresProtocol.ClaimedRow row : rows) {
                            batchIds.add(row.taskId());
                        }
                        if (lose.test(topicRef.name(), batchIds)) {
                            throw new SimulatedCrashRollback();
                        }
                    }
                });
                txCommitted = true;
            } catch (SimulatedCrashRollback _) {
                // Completion tx rolled back (losing CommitHooks + staged pushes); hand tasks back uncounted for immediate redelivery
                requeueUncountedImmediately(rows);
                wakeTopic(topicId);
                return CommitResult.ROLLED_BACK;
            } finally {
                if (!txCommitted) {
                    for (int i = 0; i < succeededHandles.size(); i++) {
                        succeededHandles.get(i).truncateStaged(baseStagedCounts[i]);
                    }
                }
            }

            for (PushOutcome pushed : committedPushes) {
                announceCommitted(pushed);
            }

            if (!failed.isEmpty() || !later.isEmpty()) {
                wakeHousekeeper();
            }
            return CommitResult.committed(NextBatch.NONE, failOutcomes);
        }

        /** Snapshots each claimed row for telemetry and reports one {@link TaskEvent.Claimed}; empty when nobody observes. */
        private Map<Long, TaskEvent.Run> emitClaimed(List<PostgresProtocol.ClaimedRow> rows) {
            if (!eventsEnabled) {
                return Map.of();
            }
            Instant claimedAt = Instant.now();
            Map<Long, TaskEvent.Run> runs = new LinkedHashMap<>(rows.size() * 2);
            for (PostgresProtocol.ClaimedRow row : rows) {
                runs.put(row.taskId(), new TaskEvent.Run(
                    topicRef.name(), row.taskId(), row.identifier(), row.claimToken(), row.failures(),
                    row.createdAt(), claimedAt, row.parentId(), row.rootId(), row.headers(), row.systemMeta()));
            }
            emit(new TaskEvent.Claimed(topicRef.name(), List.copyOf(runs.values())));
            return runs;
        }

        private void emitOutcomes(
            List<PostgresProtocol.ClaimedRow> rows,
            Map<Long, Decision> decisions,
            Map<Long, TaskEvent.Run> runs,
            Map<Long, Duration> durations,
            Duration commitDuration,
            CommitResult result
        ) {
            if (runs.isEmpty()) {
                return;
            }
            if (result.rolledBack()) {
                emitLost(rows, decisions, runs, durations, commitDuration,
                    new VardeException("Completion transaction rolled back"));
                return;
            }
            for (PostgresProtocol.ClaimedRow row : rows) {
                TaskEvent.Run run = runs.get(row.taskId());
                if (run == null) {
                    continue;
                }
                Decision d = decisions.getOrDefault(row.taskId(), MISSING_DECISION);
                Duration handler = durations.getOrDefault(row.taskId(), Duration.ZERO);
                PostgresProtocol.FailOutcome fo = result.failOutcomes().get(row.taskId());
                TaskEvent event = switch (d) {
                    case Decision.Success _ -> new TaskEvent.Completed(run, handler, commitDuration);
                    case Decision.Cancelled _ -> new TaskEvent.Cancelled(run, handler, commitDuration);
                    case Decision.Filtered f -> new TaskEvent.Filtered(run, handler, commitDuration, f.reason());
                    case Decision.Later l -> new TaskEvent.Later(run, handler, commitDuration, clampDelay(l.delay()));
                    case Decision.Retry r -> fo == null
                        ? lost(run, handler, commitDuration, d)
                        : fo.dead()
                            ? new TaskEvent.DeadLettered(run, handler, commitDuration, r.cause(), true)
                            : new TaskEvent.Retried(run, handler, commitDuration, r.cause(), r.counted(), fo.nextRun());
                    case Decision.DeadLetter dl -> fo == null
                        ? lost(run, handler, commitDuration, d)
                        : new TaskEvent.DeadLettered(run, handler, commitDuration, dl.cause(), false);
                };
                emit(event);
            }
        }

        private static TaskEvent.LostClaim lost(TaskEvent.Run run, Duration handler, Duration commit, Decision intended) {
            return new TaskEvent.LostClaim(run, handler, commit, intended,
                new VardeException("Claim fenced: task " + run.taskId() + " is no longer owned by this node"));
        }

        private void emitLost(
            List<PostgresProtocol.ClaimedRow> rows,
            Map<Long, Decision> decisions,
            Map<Long, TaskEvent.Run> runs,
            Map<Long, Duration> durations,
            Duration commitDuration,
            Throwable cause
        ) {
            if (runs.isEmpty()) {
                return;
            }
            for (PostgresProtocol.ClaimedRow row : rows) {
                TaskEvent.Run run = runs.get(row.taskId());
                if (run != null) {
                    emit(new TaskEvent.LostClaim(run, durations.getOrDefault(row.taskId(), Duration.ZERO),
                        commitDuration, decisions.getOrDefault(row.taskId(), MISSING_DECISION), cause));
                }
            }
        }

        private void requeueUncountedImmediately(List<PostgresProtocol.ClaimedRow> rows) {
            int n = rows.size();
            long[] ids = new long[n];
            int[] claims = new int[n];
            short[] kinds = new short[n];
            String[] errs = new String[n];
            @Nullable Long[] retryMs = new @Nullable Long[n];
            for (int i = 0; i < n; i++) {
                PostgresProtocol.ClaimedRow r = rows.get(i);
                ids[i] = r.taskId();
                claims[i] = r.claimToken();
                kinds[i] = 1; // uncounted
                errs[i] = "Simulated pre-commit crash for deliverTwice";
                retryMs[i] = 0L;
            }
            inTransactionVoidRetrying(dataSource, true, conn ->
                protocol.failBatch(conn, nodeId.get(), ids, claims, kinds, errs, retryMs));
        }

        /** Idle wait: longer while LISTEN is up, since other nodes' pushes and admin actions arrive as wake-ups. */
        private long idlePollMillis() {
            WakeUpBus bus = wakeUpBus;
            if (bus != null && bus.isListening()) {
                return options.effectiveListeningPollInterval().toMillis();
            }
            return options.pollInterval().toMillis();
        }

        /**
         * Parks an idle slot until a wake-up arrives or (for the single elected idle poller per topic)
         * {@code timeoutMs} elapses. Keeping one idle poller per topic avoids scaling idle DB load with
         * {@code concurrency} while handing off the poller role whenever the leader wakes or becomes busy.
         */
        private void awaitIdle(long seen, long timeoutMs) {
            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            boolean isPoller = false;
            wakeLock.lock();
            try {
                if (wakeEpoch.get() != seen) {
                    return;
                }
                idleWaiters.incrementAndGet();
                try {
                    if (!idlePollerAssigned) {
                        idlePollerAssigned = true;
                        isPoller = true;
                    }
                    while (!draining.get() && !closed.get() && !isFenced()) {
                        if (wakePermits > 0) {
                            wakePermits--;
                            return;
                        }
                        if (isPoller) {
                            if (remainingNanos <= 0) {
                                return;
                            }
                            remainingNanos = wakeCond.awaitNanos(remainingNanos);
                        } else {
                            wakeCond.await();
                            if (!idlePollerAssigned && wakePermits == 0 && !draining.get() && !closed.get() && !isFenced()) {
                                idlePollerAssigned = true;
                                isPoller = true;
                            }
                        }
                    }
                } finally {
                    int remainingWaiters = idleWaiters.decrementAndGet();
                    if (wakePermits > remainingWaiters) {
                        wakePermits = remainingWaiters;
                    }
                    if (isPoller) {
                        idlePollerAssigned = false;
                        if (remainingWaiters > 0) {
                            wakeCond.signal();
                        }
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                wakeLock.unlock();
            }
        }

        /** Waits up to {@code timeoutMs} unless a wake-up arrived since {@code seen} was read. */
        private void awaitWake(long seen, long timeoutMs) {
            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            wakeLock.lock();
            try {
                while (remainingNanos > 0 && wakeEpoch.get() == seen && !draining.get() && !closed.get() && !isFenced()) {
                    remainingNanos = wakeCond.awaitNanos(remainingNanos);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                wakeLock.unlock();
            }
        }

        /**
         * Waits up to {@code timeoutNanos} during a {@link ClaimGate.ClaimPermit.Defer}, ignoring
         * normal push wake-ups so incoming traffic never causes hot-looping while deferred.
         */
        private void awaitGateWakeNanos(long seenGateEpoch, long timeoutNanos) {
            long remainingNanos = timeoutNanos;
            wakeLock.lock();
            try {
                while (remainingNanos > 0 && gateWakeEpoch.get() == seenGateEpoch && !draining.get() && !closed.get() && !isFenced()) {
                    remainingNanos = gateWakeCond.awaitNanos(remainingNanos);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                wakeLock.unlock();
            }
        }
    }

    private static boolean isFencedSqlError(VardeException e) {
        Throwable cause = e.getCause();
        return cause instanceof SQLException sql && PostgresProtocol.SQLSTATE_FENCED.equals(sql.getSQLState());
    }

    private static Duration clampDelay(Duration d) {
        if (d.isNegative()) {
            return Duration.ZERO;
        }
        return d.compareTo(MAX_SAFE_DELAY) > 0 ? MAX_SAFE_DELAY : d;
    }

    private static void validateNoNul(String value, String field) {
        if (value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(field + " must not contain NUL characters");
        }
    }

    /** H1 fix: strips NUL characters rejected by Postgres text columns and bounds length. */
    private static String formatError(Throwable t) {
        String msg = t.getMessage();
        String base = t.getClass().getName() + (msg != null ? ": " + msg : "");
        if (base.indexOf('\0') >= 0) {
            base = base.replace("\0", "");
        }
        return base.length() > 2000 ? base.substring(0, 2000) : base;
    }

    private static String formatReason(String reason) {
        String r = reason.indexOf('\0') >= 0 ? reason.replace("\0", "") : reason;
        return r.length() > 2000 ? r.substring(0, 2000) : r;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private record FailedItem(long taskId, int claimToken, short kind, String error, @Nullable Long retryInMs) {}

    private record LaterItem(long taskId, int claimToken, Duration delay) {}

    private record FilteredItem(long taskId, int claimToken, String reason) {}

    /** A maintenance lease older than this is presumed abandoned (its node died mid-run) and is taken over. */
    private static final Duration MAINTENANCE_LEASE_STALE_AFTER = Duration.ofHours(6);

    /** Indexes smaller than this are never rebuilt for bloat alone: the space is not worth the work. */
    private static final long REINDEX_MIN_BYTES = 8L * 1024 * 1024;
    /** Stand-in decision reported for a row the handler never decided (it is retried uncounted). */
    private static final Decision MISSING_DECISION =
        Decision.retryUncounted(Duration.ZERO, new VardeException("Missing handler decision"));

    private static Duration sinceNanos(long startNanos) {
        return Duration.ofNanos(System.nanoTime() - startNanos);
    }

    /**
     * Result of one completion transaction: the prefetched next batch, whether the transaction was
     * rolled back (test crash simulation), and the per-task outcome of every failure it recorded
     * (a failed row missing from the map was fenced).
     */
    private record CommitResult(NextBatch next, boolean rolledBack, Map<Long, PostgresProtocol.FailOutcome> failOutcomes) {
        static final CommitResult ROLLED_BACK = new CommitResult(NextBatch.NONE, true, Map.of());

        static CommitResult committed(NextBatch next, Map<Long, PostgresProtocol.FailOutcome> failOutcomes) {
            return new CommitResult(next, false, failOutcomes);
        }
    }

    /**
     * The batch prefetched while committing the previous one. {@code drained} means a claim actually ran
     * (E1) and found nothing, so the worker may go idle without claiming again.
     */
    private record NextBatch(List<PostgresProtocol.ClaimedRow> rows, boolean drained) {
        static final NextBatch NONE = new NextBatch(List.of(), false);
    }

    private record StagedPush<C>(List<TaskDraft<C>> drafts, long parentId, long rootId, Map<String, String> systemMeta) {}

    private record StagedBatch(BatchDraft batch, long parentId, long rootId, Map<String, Map<String, String>> metaByTopic) {}

    /** How much a handle had staged at a point in time, to roll back what a failed attempt staged. */
    private record StagedMark(int pushes, int batches) {}

    private static final class SimulatedCrashRollback extends RuntimeException {
        SimulatedCrashRollback() {
            super(null, null, true, false);
        }
    }

    private static final class DeadlineGuard implements AutoCloseable {
        static final DeadlineGuard NOOP = new DeadlineGuard();

        private final @Nullable ScheduledExecutorService scheduler;
        private final @Nullable BatchDeadline deadline;
        private final List<? extends ActiveTaskHandle<?>> handles;
        private final AtomicBoolean done = new AtomicBoolean();
        private final AtomicReference<@Nullable ScheduledFuture<?>> pending = new AtomicReference<>();

        private DeadlineGuard() {
            this.scheduler = null;
            this.deadline = null;
            this.handles = List.of();
            this.done.set(true);
        }

        DeadlineGuard(ScheduledExecutorService scheduler, BatchDeadline deadline, List<? extends ActiveTaskHandle<?>> handles) {
            this.scheduler = scheduler;
            this.deadline = deadline;
            this.handles = handles;
            scheduleNext(deadline.remainingNanos());
        }

        private void scheduleNext(long delayNanos) {
            if (done.get() || scheduler == null) {
                return;
            }
            try {
                ScheduledFuture<?> future = scheduler.schedule(this::onTick, Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
                pending.set(future);
                if (done.get()) {
                    future.cancel(false);
                }
            } catch (RuntimeException ignored) {
                // Scheduler shut down during close()
            }
        }

        private void onTick() {
            if (done.get() || deadline == null) {
                return;
            }
            if (deadline.pass()) {
                for (ActiveTaskHandle<?> handle : handles) {
                    handle.interruptForDeadline();
                }
            } else {
                scheduleNext(deadline.remainingNanos());
            }
        }

        @Override
        public void close() {
            done.set(true);
            ScheduledFuture<?> future = pending.getAndSet(null);
            if (future != null) {
                future.cancel(false);
            }
        }
    }

    // -----------------------------------------------------------------------
    // Active task handle
    // -----------------------------------------------------------------------
    private final class ActiveTaskHandle<T> implements Task<T> {
        private final PostgresProtocol.ClaimedRow row;
        private final String topicName;
        private final @Nullable T payload;
        private final BatchDeadline batchDeadline;
        private final boolean interruptOnCancel;
        private final AtomicBoolean cancelRequested = new AtomicBoolean();
        private final AtomicReference<@Nullable Thread> runningThread = new AtomicReference<>();
        private final List<CommitHook> hooks = new CopyOnWriteArrayList<>();
        private final List<StagedPush<?>> staged = new CopyOnWriteArrayList<>();
        private final List<StagedBatch> batches = new CopyOnWriteArrayList<>();

        ActiveTaskHandle(
            PostgresProtocol.ClaimedRow row,
            String topicName,
            @Nullable T payload,
            BatchDeadline batchDeadline,
            boolean interruptOnCancel
        ) {
            this.row = row;
            this.topicName = topicName;
            this.payload = payload;
            this.batchDeadline = batchDeadline;
            this.interruptOnCancel = interruptOnCancel;
        }

        void attachThread(Thread thread) {
            runningThread.set(thread);
            if ((cancelRequested.get() && interruptOnCancel) || batchDeadline.isPassed()) {
                thread.interrupt();
            }
        }

        void detachThread() {
            runningThread.set(null);
        }

        void markCancelRequested() {
            cancelRequested.set(true);
            if (interruptOnCancel) {
                Thread t = runningThread.get();
                if (t != null) {
                    t.interrupt();
                }
            }
        }

        void interruptForDeadline() {
            Thread t = runningThread.get();
            if (t != null) {
                t.interrupt();
            }
        }

        List<CommitHook> commitHooks() {
            return hooks;
        }

        List<StagedPush<?>> stagedPushes() {
            return staged;
        }

        List<StagedBatch> stagedBatches() {
            return batches;
        }

        StagedMark stagedMark() {
            return new StagedMark(staged.size(), batches.size());
        }

        void truncateStaged(StagedMark mark) {
            while (staged.size() > mark.pushes()) {
                staged.removeLast();
            }
            while (batches.size() > mark.batches()) {
                batches.removeLast();
            }
        }

        Map<String, String> systemMeta() {
            return row.systemMeta();
        }

        @Override
        public long id() {
            return row.taskId();
        }

        @Override
        public String topic() {
            return topicName;
        }

        @Override
        public String identifier() {
            return row.identifier();
        }

        @Override
        public @Nullable Long parentId() {
            return row.parentId();
        }

        @Override
        public @Nullable Long rootId() {
            return row.rootId();
        }

        @Override
        public int claimToken() {
            return row.claimToken();
        }

        @Override
        public int failures() {
            return row.failures();
        }

        @Override
        public @Nullable T payload() {
            return payload;
        }

        @Override
        public Map<String, String> headers() {
            return row.headers();
        }

        @Override
        public Instant createdAt() {
            return row.createdAt();
        }

        @Override
        public boolean isCancelRequested() {
            return cancelRequested.get();
        }

        @Override
        public void reportProgress(int percent, @Nullable String message) {
            if (percent < 0 || percent > 100) {
                throw new IllegalArgumentException("Progress percent must be in [0, 100]: " + percent);
            }
            String clean = message != null && message.indexOf('\0') >= 0 ? message.replace("\0", "") : message;
            pendingProgress.put(row.taskId(), new PostgresProtocol.ProgressUpdate(row.taskId(), row.claimToken(), percent, clean));
        }

        @Override
        public Instant deadline() {
            return batchDeadline.instant();
        }

        @Override
        public Instant extendDeadline(Duration atLeast) {
            return batchDeadline.extend(atLeast);
        }

        @Override
        public void onCommit(CommitHook hook) {
            hooks.add(Objects.requireNonNull(hook, "hook"));
        }

        @Override
        public <C> void push(TaskDraft<C> draft) {
            Objects.requireNonNull(draft, "draft");
            long root = row.rootId() != null ? row.rootId() : row.taskId();
            List<TaskDraft<C>> intercepted = interceptPush(List.of(draft), new PushInterceptor.PushContext(row.taskId(), root));
            Map<String, String> meta = safeCaptureSystemMeta(draft.topic().name());
            staged.add(new StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
        }

        @Override
        public void pushBatch(BatchDraft batch) {
            Objects.requireNonNull(batch, "batch");
            long root = row.rootId() != null ? row.rootId() : row.taskId();
            Map<String, Map<String, String>> metaByTopic = new HashMap<>();
            for (TaskDraft<?> d : batch.children()) {
                metaByTopic.computeIfAbsent(d.topic().name(), VardeEngine.this::safeCaptureSystemMeta);
            }
            for (BatchDraft.Result r : BATCH_SLOTS) {
                TaskDraft<?> cb = batch.callback(r);
                if (cb != null) {
                    metaByTopic.computeIfAbsent(cb.topic().name(), VardeEngine.this::safeCaptureSystemMeta);
                }
            }
            batches.add(new StagedBatch(batch, row.taskId(), root, Map.copyOf(metaByTopic)));
        }

        @Override
        public <C> void pushAll(List<TaskDraft<C>> drafts) {
            Objects.requireNonNull(drafts, "drafts");
            if (drafts.isEmpty()) {
                return;
            }
            List<TaskDraft<C>> copy = List.copyOf(drafts);
            String firstTopic = copy.getFirst().topic().name();
            for (int i = 1; i < copy.size(); i++) {
                if (!copy.get(i).topic().name().equals(firstTopic)) {
                    throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
                }
            }
            long root = row.rootId() != null ? row.rootId() : row.taskId();
            List<TaskDraft<C>> intercepted = interceptPush(copy, new PushInterceptor.PushContext(row.taskId(), root));
            Map<String, String> meta = safeCaptureSystemMeta(firstTopic);
            staged.add(new StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
        }
    }

    // -----------------------------------------------------------------------
    // Admin implementation
    // -----------------------------------------------------------------------
    private final class AdminImpl implements VardeAdmin {

        @Override
        public TopicStats stats(TopicRef<?> topic) {
            return stats(topic.name());
        }

        @Override
        public TopicStats stats(String topic) {
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return new TopicStats(0, 0, 0, 0);
                }
                return protocol.topicStats(conn, tid);
            });
        }

        @Override
        public List<DeadLetterTask> deadLetters(TopicRef<?> topic, int limit) {
            return deadLetters(topic.name(), limit);
        }

        @Override
        public List<DeadLetterTask> deadLetters(String topic, int limit) {
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.deadLetters(conn, tid, topic, limit);
            });
        }

        @Override
        public List<DeadLetterTask> deadLetters(TopicRef<?> topic, long afterTaskId, int limit) {
            return deadLetters(Objects.requireNonNull(topic, "topic").name(), afterTaskId, limit);
        }

        @Override
        public List<DeadLetterTask> deadLetters(String topic, long afterTaskId, int limit) {
            Objects.requireNonNull(topic, "topic");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.deadLetters(conn, tid, topic, afterTaskId, limit);
            });
        }

        /** Runs a bulk mutation on the selector's topic (validated first); an unknown topic affects nothing. */
        private PostgresProtocol.TopicEffect bulk(
            Selector selector, AdminTarget.Kind kind, TargetWork work
        ) {
            Objects.requireNonNull(selector, "selector");
            AdminTarget.validate(selector, kind);
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, selector.topic());
                if (tid == null) {
                    return new PostgresProtocol.TopicEffect(0, Set.of());
                }
                return work.apply(conn, AdminTarget.selector(tid, selector));
            });
        }

        @Override
        public int reviveDeadLetters(Selector selector) {
            PostgresProtocol.TopicEffect revived = bulk(selector, AdminTarget.Kind.DEAD_LETTER, protocol::reviveDeadLetters);
            announceTopics(revived.topicIds());
            return revived.affected();
        }

        @Override
        public int discardDeadLetters(Selector selector) {
            PostgresProtocol.TopicEffect discarded =
                bulk(selector, AdminTarget.Kind.DEAD_LETTER, protocol::discardDeadLetters);
            announceTopics(discarded.topicIds());
            return discarded.affected();
        }

        @Override
        public int runNow(Selector selector) {
            PostgresProtocol.TopicEffect promoted = bulk(selector, AdminTarget.Kind.QUEUE, protocol::runNow);
            announceTopics(promoted.topicIds());
            return promoted.affected();
        }

        @Override
        public int cancel(Selector selector) {
            PostgresProtocol.TopicEffect cancelled = bulk(selector, AdminTarget.Kind.QUEUE, protocol::cancelTasks);
            announceTopics(cancelled.topicIds());
            return cancelled.affected();
        }

        @Override
        public int reschedule(Instant runAt, long... taskIds) {
            Objects.requireNonNull(runAt, "runAt");
            if (taskIds.length == 0) {
                return 0;
            }
            return afterReschedule(inTransaction(dataSource,
                conn -> protocol.reschedule(conn, AdminTarget.ids(taskIds), runAt)));
        }

        @Override
        public int reschedule(Selector selector, Instant runAt) {
            Objects.requireNonNull(runAt, "runAt");
            return afterReschedule(bulk(selector, AdminTarget.Kind.QUEUE,
                (conn, target) -> protocol.reschedule(conn, target, runAt)));
        }

        private int afterReschedule(PostgresProtocol.TopicEffect moved) {
            if (moved.affected() > 0) {
                // Tasks moved to now (or earlier) are ready: wake workers everywhere. Tasks moved to a time before
                // the housekeeper's next planned wake-up need it to recompute next_wake_at.
                announceTopics(moved.topicIds());
                wakeHousekeeper();
            }
            return moved.affected();
        }

        @Override
        public int reprioritize(int priority, long... taskIds) {
            short p = checkPriority(priority);
            if (taskIds.length == 0) {
                return 0;
            }
            return inTransaction(dataSource, conn -> protocol.reprioritize(conn, AdminTarget.ids(taskIds), p))
                .affected();
        }

        @Override
        public int reprioritize(Selector selector, int priority) {
            short p = checkPriority(priority);
            Objects.requireNonNull(selector, "selector");
            AdminTarget.validate(selector, AdminTarget.Kind.QUEUE);
            Optional<Integer> changed = inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, selector.topic());
                if (tid == null) {
                    return Optional.of(0);
                }
                if (protocol.topicOrdering(conn, tid).orElse((short) 0) == 1) {
                    return Optional.<Integer>empty();
                }
                return Optional.of(protocol.reprioritize(conn, AdminTarget.selector(tid, selector), p).affected());
            });
            return changed.orElseThrow(() -> new IllegalArgumentException(
                "reprioritize is not supported on SINGULAR topic '" + selector.topic()
                    + "': per-key order is (priority, task id) and must not change once pushed"));
        }

        private static short checkPriority(int priority) {
            if (priority < Short.MIN_VALUE || priority > Short.MAX_VALUE) {
                throw new IllegalArgumentException("priority out of smallint range: " + priority);
            }
            return (short) priority;
        }

        @Override
        public ReplayResult replay(Selector selector) {
            Objects.requireNonNull(selector, "selector");
            AdminTarget.validate(selector, AdminTarget.Kind.OUTCOME);
            List<PostgresProtocol.Replayed> replayed = inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, selector.topic());
                if (tid == null) {
                    return List.<PostgresProtocol.Replayed>of();
                }
                return protocol.replayOutcomes(conn, AdminTarget.selector(tid, selector));
            });
            if (replayed.isEmpty()) {
                return new ReplayResult(0, selector.afterTaskId());
            }
            announceTopic(replayed.getFirst().topicId());
            return new ReplayResult(replayed.size(), replayed.getLast().originalTaskId());
        }

        @Override
        public int reviveDeadLetters(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            PostgresProtocol.TopicEffect revived = inTransaction(dataSource, conn -> protocol.reviveDeadLetters(conn, taskIds));
            announceTopics(revived.topicIds());
            return revived.affected();
        }

        @Override
        public <T> Optional<Long> reviveWithPayload(TopicRef<T> topic, long taskId, @Nullable T newPayload) {
            Objects.requireNonNull(topic, "topic");
            PayloadCodec<T> codec = resolveCodec(topic.payloadType());
            byte[] encoded = newPayload != null ? codec.encode(newPayload) : null;
            if (maxPayloadBytes > 0 && encoded != null && encoded.length > maxPayloadBytes) {
                throw new IllegalArgumentException(
                    "Encoded payload for topic '" + topic.name() + "' is " + encoded.length
                        + " bytes, exceeding maxPayloadBytes=" + maxPayloadBytes);
            }
            if (encoded != null) {
                // Round-trip decode check before mutating Postgres
                codec.decode(encoded);
            }
            Optional<PostgresProtocol.NewTask> revived = inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic.name());
                if (tid == null) {
                    return Optional.empty();
                }
                return protocol.reviveDeadLetterWithPayload(conn, tid, taskId, codec.contentType(), encoded)
                    .map(newId -> new PostgresProtocol.NewTask(newId, tid));
            });
            revived.ifPresent(r -> announceTopic(r.topicId()));
            return revived.map(PostgresProtocol.NewTask::taskId);
        }

        @Override
        public int discardDeadLetters(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            PostgresProtocol.TopicEffect discarded = inTransaction(dataSource, conn -> protocol.discardDeadLetters(conn, taskIds));
            // Discarding a dead letter may unblock a SINGULAR lane with blockLaneOnDeadLetter=true on any node
            announceTopics(discarded.topicIds());
            return discarded.affected();
        }

        @Override
        public int runNow(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            PostgresProtocol.TopicEffect promoted = inTransaction(dataSource, conn -> protocol.runNow(conn, taskIds));
            announceTopics(promoted.topicIds());
            return promoted.affected();
        }

        @Override
        public int cancel(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            PostgresProtocol.TopicEffect cancelled = inTransaction(dataSource, conn -> protocol.cancelTasks(conn, taskIds));
            // A cancelled queued task can free its SINGULAR key for the next task on any node
            announceTopics(cancelled.topicIds());
            return cancelled.affected();
        }

        @Override
        public boolean pause(TopicRef<?> topic) {
            return pause(Objects.requireNonNull(topic, "topic").name());
        }

        @Override
        public boolean pause(String topic) {
            Objects.requireNonNull(topic, "topic");
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                return tid != null && protocol.pauseTopic(conn, tid);
            });
        }

        @Override
        public boolean resume(TopicRef<?> topic) {
            return resume(Objects.requireNonNull(topic, "topic").name());
        }

        @Override
        public boolean resume(String topic) {
            Objects.requireNonNull(topic, "topic");
            Optional<Short> resumed = inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                return tid != null && protocol.resumeTopic(conn, tid) ? Optional.of(tid) : Optional.<Short>empty();
            });
            resumed.ifPresent(VardeEngine.this::announceTopic);
            return resumed.isPresent();
        }

        @Override
        public Optional<DeletedTopic> deleteTopic(TopicRef<?> topic) {
            return deleteTopic(Objects.requireNonNull(topic, "topic").name());
        }

        @Override
        public Optional<DeletedTopic> deleteTopic(String topic) {
            Objects.requireNonNull(topic, "topic");
            for (TopicRegistration<?> reg : registrations) {
                if (reg.ref().name().equals(topic)) {
                    throw new TopicInUseException("Topic '" + topic + "' is registered on this node;"
                        + " remove it from every node's configuration before deleting it");
                }
            }
            Optional<AdminStore.DroppedTopic> maybeDropped =
                inTransaction(dataSource, conn -> protocol.dropTopic(conn, topic));
            if (maybeDropped.isEmpty()) {
                return Optional.empty();
            }
            AdminStore.DroppedTopic dropped = maybeDropped.get();
            // Forget the cached id so a later push to this name creates a fresh topic row
            topicIds.remove(topic, dropped.topicId());
            long outcomes = 0;
            int batch;
            do {
                batch = inTransaction(dataSource,
                    conn -> protocol.purgeDroppedTopicOutcomes(conn, dropped.topicId(), PURGE_BATCH));
                outcomes += batch;
            } while (batch == PURGE_BATCH);
            return Optional.of(new DeletedTopic(topic, dropped.deadLetters(), outcomes));
        }

        @Override
        public Optional<Long> replay(long taskId, Instant completedAt) {
            Objects.requireNonNull(completedAt, "completedAt");
            Optional<PostgresProtocol.NewTask> replayed =
                inTransaction(dataSource, conn -> protocol.replayOutcome(conn, taskId, completedAt));
            replayed.ifPresent(r -> announceTopic(r.topicId()));
            return replayed.map(PostgresProtocol.NewTask::taskId);
        }

        @Override
        public List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit) {
            return recentOutcomes(Objects.requireNonNull(topic, "topic").name(), limit);
        }

        @Override
        public List<CompletedTask> recentOutcomes(String topic, int limit) {
            Objects.requireNonNull(topic, "topic");
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.recentOutcomes(conn, tid, topic, limit);
            });
        }

        @Override
        public List<CompletedTask> outcomes(
            TopicRef<?> topic,
            Instant from,
            Instant to,
            @Nullable Outcome outcome,
            @Nullable OutcomeCursor before,
            int limit
        ) {
            return outcomes(Objects.requireNonNull(topic, "topic").name(), from, to, outcome, before, limit);
        }

        @Override
        public List<CompletedTask> outcomes(
            String topic,
            Instant from,
            Instant to,
            @Nullable Outcome outcome,
            @Nullable OutcomeCursor before,
            int limit
        ) {
            Objects.requireNonNull(topic, "topic");
            checkWindow(from, to);
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.outcomes(conn, tid, topic, from, to, outcome, before, limit);
            });
        }

        @Override
        public OutcomeCounts outcomeCounts(TopicRef<?> topic, Instant from, Instant to) {
            return outcomeCounts(Objects.requireNonNull(topic, "topic").name(), from, to);
        }

        @Override
        public OutcomeCounts outcomeCounts(String topic, Instant from, Instant to) {
            Objects.requireNonNull(topic, "topic");
            checkWindow(from, to);
            List<OutcomeCounts> counts = inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.outcomeCounts(conn, tid, from, to);
            });
            return counts.isEmpty() ? new OutcomeCounts(topic, from, to, Map.of()) : counts.getFirst();
        }

        @Override
        public List<OutcomeCounts> outcomeCounts(Instant from, Instant to) {
            checkWindow(from, to);
            return inTransaction(dataSource, conn -> protocol.outcomeCounts(conn, null, from, to));
        }

        private static void checkWindow(Instant from, Instant to) {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
            if (from.isAfter(to)) {
                throw new IllegalArgumentException("from must not be after to");
            }
        }

        @Override
        public Optional<TaskSummary> find(long taskId) {
            return inTransaction(dataSource, conn -> protocol.findTask(conn, taskId));
        }

        @Override
        public Optional<BatchInfo> batch(long batchId) {
            return inTransaction(dataSource, conn -> batchStore.find(conn, batchId));
        }

        @Override
        public List<AttemptError> attemptErrors(long taskId) {
            return inTransaction(dataSource, conn -> protocol.attemptErrors(conn, taskId));
        }

        @Override
        public List<TaskSummary> searchByIdentifier(String identifier, int limit) {
            Objects.requireNonNull(identifier, "identifier");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            return inTransaction(dataSource, conn -> protocol.searchByIdentifier(conn, identifier, limit));
        }

        @Override
        public List<TopicInfo> topics() {
            return inTransaction(dataSource, conn -> protocol.listTopics(conn, enabledWorkerTopics));
        }

        @Override
        public List<NodeInfo> nodes() {
            return inTransaction(dataSource, protocol::listNodes);
        }

        @Override
        public List<ActiveTaskInfo> activeTasks(TopicRef<?> topic, int limit) {
            return activeTasks(Objects.requireNonNull(topic, "topic").name(), limit);
        }

        @Override
        public List<ActiveTaskInfo> activeTasks(String topic, int limit) {
            Objects.requireNonNull(topic, "topic");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.activeTasks(conn, tid, topic, limit);
            });
        }

        @Override
        public List<QueuedTask> queuedTasks(TopicRef<?> topic, @Nullable QueueState state, long afterTaskId, int limit) {
            return queuedTasks(Objects.requireNonNull(topic, "topic").name(), state, afterTaskId, limit);
        }

        @Override
        public List<QueuedTask> queuedTasks(String topic, @Nullable QueueState state, long afterTaskId, int limit) {
            Objects.requireNonNull(topic, "topic");
            if (limit < 1) {
                throw new IllegalArgumentException("limit must be >= 1");
            }
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic);
                if (tid == null) {
                    return List.of();
                }
                return protocol.queuedTasks(conn, tid, topic, state, afterTaskId, limit);
            });
        }

        @Override
        public List<TopicQueueSnapshot> queueSnapshots() {
            return inTransaction(dataSource, protocol::queueSnapshots);
        }

        @Override
        public List<IndexStats> indexStats() {
            return VardeEngine.this.indexStats().stream()
                .map(i -> new IndexStats(i.name(), i.sizeBytes(), i.estimatedBloat(), i.valid()))
                .toList();
        }
    }

    @FunctionalInterface
    private interface TargetWork {
        PostgresProtocol.TopicEffect apply(Connection conn, AdminTarget target) throws SQLException;
    }
}
