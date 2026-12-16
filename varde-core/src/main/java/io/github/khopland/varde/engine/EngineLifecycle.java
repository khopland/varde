package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;
import io.github.khopland.varde.extension.TopicRuntime;

import org.jspecify.annotations.Nullable;

/** Start-up (schema, node registration, schedulers, extensions, topic workers) and graceful shutdown with drain. */
final class EngineLifecycle {

    private final VardeEngine engine;

    EngineLifecycle(VardeEngine engine) {
        this.engine = engine;
    }

    void registerInMemory(Varde.TopicRegistration<?> registration) {
        Varde.TopicRegistration<?> resolved = engine.applyDefaultRetention(registration);
        String name = resolved.ref().name();
        if (engine.registrations.putIfAbsent(name, resolved) != null) {
            throw new IllegalArgumentException("Duplicate topic registration: " + name);
        }
        if (engine.isWorkerEnabled(resolved)) {
            engine.enabledWorkerTopics.add(name);
            TopicOptions opts = resolved.options();
            if (opts != null) {
                engine.activeWorkerTopicOptions.put(name, opts);
            }
        }
    }

    short persistTopic(Connection conn, Varde.TopicRegistration<?> reg) throws SQLException {
        TopicOptions opts = reg.options();
        return opts != null
            ? engine.protocol.ensureTopic(conn, reg.ref().name(), opts)
            : engine.protocol.getOrCreateTopic(conn, reg.ref().name());
    }

    <T> void mountTopic(Varde.TopicRegistration<T> registration) {
        Objects.requireNonNull(registration, "registration");
        Varde.TopicRegistration<T> bound = engine.applyDefaultRetention(registration);
        String name = bound.ref().name();

        engine.topicLifecycleLock.lock();
        try {
            if (engine.draining.get() || engine.closed.get()) {
                throw new IllegalStateException("Cannot mount topic '" + name + "' while engine is draining or closed");
            }
            if (engine.registrations.containsKey(name)) {
                throw new IllegalArgumentException("Duplicate topic registration: " + name);
            }
            if (!engine.started.get()) {
                registerInMemory(bound);
                return;
            }

            short tid = engine.tx.inTransaction(engine.dataSource, conn -> persistTopic(conn, bound));
            engine.topicIds.put(name, tid);
            engine.pushInterceptorsByTopic.remove(name);

            boolean workerEnabled = engine.isWorkerEnabled(bound);
            registerInMemory(bound);

            TopicRuntime runtime = new TopicRuntime(tid, bound.ref(), bound.options(), workerEnabled);
            List<TopicExtension> notified = new ArrayList<>(engine.startedExtensions.size());
            try {
                for (TopicExtension ext : engine.startedExtensions) {
                    ext.onTopicMounted(runtime);
                    notified.add(ext);
                }
                if (workerEnabled) {
                    startTopicWorker(tid, bound);
                }
            } catch (Throwable t) {
                engine.registrations.remove(name, bound);
                engine.enabledWorkerTopics.remove(name);
                engine.activeWorkerTopicOptions.remove(name);
                engine.pushInterceptorsByTopic.remove(name);
                TopicWorker<?> startedWorker = engine.workersByTopicId.remove(tid);
                if (startedWorker != null) {
                    startedWorker.drainAndStop(Duration.ZERO);
                }
                notifyExtensionsUnmounted(notified, runtime);
                throw t;
            }
        } finally {
            engine.topicLifecycleLock.unlock();
        }
    }

    boolean unmountTopic(String topicName, Duration drainTimeout) {
        Objects.requireNonNull(topicName, "topicName");
        Objects.requireNonNull(drainTimeout, "drainTimeout");
        if (drainTimeout.isNegative()) {
            throw new IllegalArgumentException("drainTimeout must be >= 0");
        }

        Varde.TopicRegistration<?> removed;
        boolean hadWorker;
        @Nullable Short tid;
        @Nullable TopicWorker<?> worker;
        boolean notifyExtensions;

        engine.topicLifecycleLock.lock();
        try {
            removed = engine.registrations.remove(topicName);
            if (removed == null) {
                return false;
            }
            hadWorker = engine.enabledWorkerTopics.remove(topicName);
            engine.activeWorkerTopicOptions.remove(topicName);
            engine.pushInterceptorsByTopic.remove(topicName);
            tid = engine.topicIds.get(topicName);
            worker = tid != null ? engine.workersByTopicId.remove(tid) : null;
            notifyExtensions = engine.started.get() && !engine.closed.get() && tid != null;
        } finally {
            engine.topicLifecycleLock.unlock();
        }

        if (worker != null) {
            worker.drainAndStop(drainTimeout);
        }
        if (notifyExtensions && tid != null) {
            TopicRuntime runtime = new TopicRuntime(tid, removed.ref(), removed.options(), hadWorker);
            notifyExtensionsUnmounted(new ArrayList<>(engine.startedExtensions), runtime);
        }
        return true;
    }

    private void notifyExtensionsUnmounted(List<TopicExtension> extensions, TopicRuntime runtime) {
        for (int i = extensions.size() - 1; i >= 0; i--) {
            TopicExtension ext = extensions.get(i);
            try {
                ext.onTopicUnmounted(runtime);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                VardeEngine.log.warn("Extension '{}' onTopicUnmounted({}) failed: {}",
                    ext.name(), runtime.name(), t.getMessage());
            }
        }
    }

    void start() {
        boolean transitioned = false;
        engine.topicLifecycleLock.lock();
        try {
            if (!engine.started.compareAndSet(false, true)) {
                return;
            }
            transitioned = true;
            engine.draining.set(false);
            engine.closed.set(false);
            engine.fenced.set(false);

            try {
                OptionalInt poolMax = PoolInfo.maximumSize(engine.rawDataSource);
                if (poolMax.isPresent() && engine.maxDbInFlight > poolMax.getAsInt()) {
                    VardeEngine.log.warn("maxDbInFlight ({}) exceeds DataSource maximumPoolSize ({}); workers may queue on the connection pool",
                        engine.maxDbInFlight, poolMax.getAsInt());
                }

                if (engine.migrateSchema) {
                    SchemaMigrator.migrate(engine.rawDataSource, engine.schema);
                }

                List<Varde.TopicRegistration<?>> startupRegs = List.copyOf(engine.registrations.values());
                // M-9: Anchor local lease watchdog BEFORE the registration transaction starts
                long regStartNanos = System.nanoTime();
                long id = engine.tx.inTransaction(engine.dataSource, conn -> {
                    if (engine.managePartitions) {
                        engine.protocol.ensurePartitions(conn);
                    }
                    for (Varde.TopicRegistration<?> reg : startupRegs) {
                        short tid = persistTopic(conn, reg);
                        engine.topicIds.put(reg.ref().name(), tid);
                    }
                    return engine.processingEnabled ? engine.protocol.registerNode(conn, engine.nodeName, engine.nodeLease) : 0L;
                });
                engine.nodeId.set(id);
                engine.lastHeartbeatOk.set(true);
                engine.lastHeartbeatAt.set(Instant.now());
                engine.lastHeartbeatSuccessNanos.set(engine.processingEnabled ? regStartNanos : 0L);

                this.engine.notifyScheduler = singleThreadScheduler("varde-notify-" + id, true);
                // Always start LISTEN on processing nodes (even with 0 initial topics) so runtime-mounted topics receive wake-ups immediately.
                boolean shouldListen = engine.processingEnabled && engine.listenNotifications;
                this.engine.wakeUpBus = new WakeUpBus(
                    engine.rawDataSource,
                    id,
                    engine.listenNotifications,
                    shouldListen,
                    engine.notifyScheduler,
                    engine::wakeTopic,
                    engine::onListenEstablished,
                    WakeUpBus.DEFAULT_COALESCE_WINDOW,
                    engine.schema.notifyChannel(),
                    engine.schema.familyNotifyChannel(),
                    engine::handleFamilyNotification
                );
                this.engine.wakeUpBus.start();

                // Initialize worker/deadline executors before extensions start so extensions (e.g. VardeFeeds)
                // that mount topics inside onStart() can immediately start their TopicWorkers.
                if (engine.processingEnabled) {
                    this.engine.deadlineScheduler = singleThreadScheduler("varde-deadline-" + id, true);
                    this.engine.workerExecutor = Executors.newVirtualThreadPerTaskExecutor();
                }

                // Every node starts its extensions: push-only nodes still run their push interceptors, and
                // onStart/onClose must bracket those (workerTopics() is empty and nodeId() is 0 there)
                startExtensions();

                if (!engine.processingEnabled) {
                    return;
                }

                this.engine.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                    Thread.ofPlatform().daemon(true).name("varde-hb-" + id).unstarted(r));
                this.engine.maintenanceScheduler = Executors.newSingleThreadScheduledExecutor(r ->
                    Thread.ofPlatform().daemon(true).name("varde-maint-" + id).unstarted(r));

                long hbMs = engine.heartbeatInterval.toMillis();
                var _ = engine.heartbeatScheduler.scheduleWithFixedDelay(engine.housekeeper::runHeartbeatTick, hbMs, hbMs, TimeUnit.MILLISECONDS);

                // Partition DDL only when this node manages partitions; the short-retention purge and stopped-node prune are DML and always run
                var _ = engine.maintenanceScheduler.scheduleWithFixedDelay(engine.housekeeper::runMaintenance, 1, 6, TimeUnit.HOURS);

                this.engine.housekeeperThread = Thread.ofVirtual().name("varde-housekeeper-" + id).start(engine.housekeeper::housekeepLoop);

                for (Varde.TopicRegistration<?> reg : startupRegs) {
                    if (engine.enabledWorkerTopics.contains(reg.ref().name())) {
                        short tid = Objects.requireNonNull(engine.topicIds.get(reg.ref().name()));
                        startTopicWorker(tid, reg);
                    }
                }
            } catch (Throwable t) {
                if (engine.workerExecutor != null) {
                    engine.workerExecutor.shutdownNow();
                    engine.workerExecutor = null;
                }
                if (engine.heartbeatScheduler != null) {
                    engine.heartbeatScheduler.shutdownNow();
                    engine.heartbeatScheduler = null;
                }
                if (engine.maintenanceScheduler != null) {
                    engine.maintenanceScheduler.shutdownNow();
                    engine.maintenanceScheduler = null;
                }
                if (engine.deadlineScheduler != null) {
                    engine.deadlineScheduler.shutdownNow();
                    engine.deadlineScheduler = null;
                }
                if (engine.housekeeperThread != null) {
                    engine.housekeeperThread.interrupt();
                    engine.housekeeperThread = null;
                }
                closeStartedExtensions();
                if (engine.wakeUpBus != null) {
                    engine.wakeUpBus.close();
                    engine.wakeUpBus = null;
                }
                if (engine.notifyScheduler != null) {
                    engine.notifyScheduler.shutdownNow();
                    engine.notifyScheduler = null;
                }
                // L7: Reset started flag if startup fails so caller can retry or inspect cleanly
                engine.started.set(false);
                transitioned = false;
                throw t;
            }
        } finally {
            engine.topicLifecycleLock.unlock();
        }
        if (transitioned) {
            engine.onEngineStarted();
        }
    }

    void startExtensions() {
        if (engine.extensions.isEmpty()) {
            return;
        }
        Map<String, TopicOptions> unmodifiableTopics = Collections.unmodifiableMap(engine.activeWorkerTopicOptions);
        ExtensionContext ctx = new ExtensionContext() {
                    @Override
                    public DataSource dataSource() {
                return engine.dataSource;
            }

                    @Override
                    public long nodeId() {
                return engine.nodeId.get();
            }

                    @Override
                    public InstantSource clock() {
                return engine::engineNow;
            }

                    @Override
                    public Duration clockOffset() {
                return engine.currentClockOffset();
            }

                    @Override
                    public boolean migrateSchema() {
                return engine.migrateSchema;
            }

                    @Override
                    public String schema() {
                return engine.schema.name();
            }

                    @Override
                    public VardeAdmin admin() {
                return engine.admin();
            }

                    @Override
                    public Varde varde() {
                return engine;
            }

                    @Override
                    public PayloadCodecs codecs() {
                return engine.codecs;
            }

                    @Override
                    public TransactionBinding transactionBinding() {
                return engine.transactionBinding;
            }

                    @Override
                    public Map<String, TopicOptions> workerTopics() {
                return unmodifiableTopics;
            }

                    @Override
                    public void wakeTopic(String topic) {
                engine.wakeTopicForGate(Objects.requireNonNull(topic, "topic"));
            }

                    @Override
                    public void announceReady(String topic) {
                engine.announceReady(topic);
                engine.wakeTopicForGate(topic);
            }
        };

        for (TopicExtension ext : engine.extensions) {
            ext.onStart(ctx);
            engine.startedExtensions.add(ext);
        }
    }

    void closeStartedExtensions() {
        List<TopicExtension> toClose = new ArrayList<>(engine.startedExtensions);
        engine.startedExtensions.clear();
        for (int i = toClose.size() - 1; i >= 0; i--) {
            TopicExtension ext = toClose.get(i);
            try {
                ext.onClose();
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                VardeEngine.log.warn("Extension '{}' onClose() failed: {}", ext.name(), t.getMessage());
            }
        }
    }

    <T> void startTopicWorker(short topicId, Varde.TopicRegistration<T> reg) {
        PayloadCodec<T> codec = engine.pushes.resolveCodec(reg.ref().payloadType());
        TopicOptions options = Objects.requireNonNull(reg.options(), "Worker topic requires TopicOptions");
        String topicName = reg.ref().name();

        List<ClaimGate> claimGates = new ArrayList<>();
        List<TaskInterceptor> taskInterceptors = new ArrayList<>();
        List<BatchInterceptor> batchInterceptors = new ArrayList<>();
        for (TopicExtension ext : engine.startedExtensions) {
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

        List<BatchContextRegistration<?>> matchingContexts = new ArrayList<>();
        if (!engine.batchContexts.isEmpty()) {
            Map<Class<?>, String> boundBy = new HashMap<>();
            for (BatchContextRegistration<?> ctxReg : engine.batchContexts) {
                if (!ctxReg.appliesTo(topicName, options)) {
                    continue;
                }
                for (Class<?> type : ctxReg.types()) {
                    String existing = boundBy.putIfAbsent(type, ctxReg.name());
                    if (existing != null) {
                        throw new IllegalStateException(
                            "Duplicate BatchContext binding for " + type.getName() + " on topic '" + topicName
                                + "' (registered by '" + existing + "' and '" + ctxReg.name() + "')");
                    }
                }
                matchingContexts.add(ctxReg);
            }
        }

        TaskHandler<T> effectiveSingle = wrapSingleHandler(reg.singleHandler(), taskInterceptors);
        BatchHandler<T> effectiveBatch = wrapBatchHandler(reg.batchHandler(), batchInterceptors);
        TopicWorker<T> worker = new TopicWorker<>(
            engine,
            topicId,
            reg.ref(),
            options,
            effectiveSingle,
            effectiveBatch,
            codec,
            List.copyOf(claimGates),
            matchingContexts.toArray(BatchContextRegistration<?>[]::new)
        );
        engine.workersByTopicId.put(topicId, worker);
        worker.start();
    }

    static <T> @Nullable TaskHandler<T> wrapSingleHandler(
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

    static <T> @Nullable BatchHandler<T> wrapBatchHandler(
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

    void close() {
        engine.topicLifecycleLock.lock();
        try {
            if (!engine.draining.compareAndSet(false, true)) {
                return;
            }
        } finally {
            engine.topicLifecycleLock.unlock();
        }
        // H3: Phase 1 of graceful shutdown — stop claiming new tasks, keep heartbeats & commits alive while draining!
        engine.wakeAllTopicsForGate();
        engine.wakeHousekeeper();

        if (engine.workerExecutor != null) {
            engine.workerExecutor.shutdown();
            try {
                if (!engine.workerExecutor.awaitTermination(engine.shutdownDrainTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    engine.forceShutdown.set(true);
                    engine.workerExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                engine.forceShutdown.set(true);
                engine.workerExecutor.shutdownNow();
            }
        }

        // H3: Phase 2 — workers have drained; now tear down extensions, heartbeats, NOTIFY, maintenance, and unregister node
        engine.closed.set(true);
        engine.wakeHousekeeper();
        closeStartedExtensions();

        if (engine.wakeUpBus != null) {
            engine.wakeUpBus.close();
        }
        if (engine.heartbeatScheduler != null) {
            engine.heartbeatScheduler.shutdownNow();
        }
        if (engine.maintenanceScheduler != null) {
            engine.maintenanceScheduler.shutdownNow();
        }
        if (engine.notifyScheduler != null) {
            engine.notifyScheduler.shutdownNow();
        }
        if (engine.deadlineScheduler != null) {
            engine.deadlineScheduler.shutdownNow();
        }
        if (engine.housekeeperThread != null) {
            engine.housekeeperThread.interrupt();
        }

        long id = engine.nodeId.get();
        if (id > 0 && !engine.fenced.get()) {
            try {
                engine.tx.inTransactionDirect(engine.heartbeatDataSource, conn -> engine.protocol.unregisterNode(conn, id));
            } catch (RuntimeException e) {
                VardeEngine.log.debug("Failed to unregister node {} on shutdown: {}", id, e.getMessage());
            }
        }
    }

    private static ScheduledExecutorService singleThreadScheduler(String name, boolean removeOnCancel) {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r ->
            Thread.ofPlatform().daemon(true).name(name).unstarted(r));
        executor.setRemoveOnCancelPolicy(removeOnCancel);
        return executor;
    }
}
