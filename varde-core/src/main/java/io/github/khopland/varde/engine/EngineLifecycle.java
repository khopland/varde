package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;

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

import org.jspecify.annotations.Nullable;

/** Start-up (schema, node registration, schedulers, extensions, topic workers) and graceful shutdown with drain. */
final class EngineLifecycle {

    private final VardeEngine engine;

    EngineLifecycle(VardeEngine engine) {
        this.engine = engine;
    }

    void start() {
        if (!engine.started.compareAndSet(false, true)) {
            return;
        }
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

            // M-9: Anchor local lease watchdog BEFORE the registration transaction starts
            long regStartNanos = System.nanoTime();
            long id = engine.tx.inTransaction(engine.dataSource, conn -> {
                if (engine.managePartitions) {
                    engine.protocol.ensurePartitions(conn);
                }
                for (Varde.TopicRegistration<?> reg : engine.registrations) {
                    TopicOptions opts = reg.options();
                    short tid = opts != null
                        ? engine.protocol.ensureTopic(conn, reg.ref().name(), opts)
                        : engine.protocol.getOrCreateTopic(conn, reg.ref().name());
                    engine.topicIds.put(reg.ref().name(), tid);
                }
                return engine.processingEnabled ? engine.protocol.registerNode(conn, engine.nodeName, engine.nodeLease) : 0L;
            });
            engine.nodeId.set(id);
            engine.lastHeartbeatOk.set(true);
            engine.lastHeartbeatAt.set(Instant.now());
            engine.lastHeartbeatSuccessNanos.set(engine.processingEnabled ? regStartNanos : 0L);

            this.engine.notifyScheduler = singleThreadScheduler("varde-notify-" + id, true);
            boolean shouldListen = engine.processingEnabled && engine.listenNotifications && !engine.enabledWorkerTopics.isEmpty();
            this.engine.wakeUpBus = new WakeUpBus(engine.rawDataSource, id, engine.listenNotifications, shouldListen, engine.notifyScheduler,
                engine::wakeTopic, engine::wakeOnePerTopic, WakeUpBus.DEFAULT_COALESCE_WINDOW, engine.schema.notifyChannel());
            this.engine.wakeUpBus.start();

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
            this.engine.deadlineScheduler = singleThreadScheduler("varde-deadline-" + id, true);
            this.engine.workerExecutor = Executors.newVirtualThreadPerTaskExecutor();

            long hbMs = engine.heartbeatInterval.toMillis();
            var _ = engine.heartbeatScheduler.scheduleWithFixedDelay(engine.housekeeper::runHeartbeatTick, hbMs, hbMs, TimeUnit.MILLISECONDS);

            // Partition DDL only when this node manages partitions; the short-retention purge and stopped-node prune are DML and always run
            var _ = engine.maintenanceScheduler.scheduleWithFixedDelay(engine.housekeeper::runMaintenance, 1, 6, TimeUnit.HOURS);

            this.engine.housekeeperThread = Thread.ofVirtual().name("varde-housekeeper-" + id).start(engine.housekeeper::housekeepLoop);

            for (Varde.TopicRegistration<?> reg : engine.registrations) {
                if (reg.hasWorker() && engine.enabledWorkerTopics.contains(reg.ref().name())) {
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
            throw t;
        }
    }

    void startExtensions() {
        if (engine.extensions.isEmpty()) {
            return;
        }
        Map<String, TopicOptions> activeWorkerTopics = new LinkedHashMap<>();
        for (Varde.TopicRegistration<?> reg : engine.registrations) {
            String name = reg.ref().name();
            if (reg.hasWorker() && engine.enabledWorkerTopics.contains(name) && reg.options() != null) {
                activeWorkerTopics.put(name, reg.options());
            }
        }
        Map<String, TopicOptions> unmodifiableTopics = Collections.unmodifiableMap(activeWorkerTopics);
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
            List.copyOf(claimGates)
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
        if (!engine.draining.compareAndSet(false, true)) {
            return;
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
