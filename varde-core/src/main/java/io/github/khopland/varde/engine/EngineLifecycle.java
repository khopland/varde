package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.Pipeline;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TransactionBinding;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.ClaimGate;
import io.github.khopland.varde.extension.ExtensionContext;
import io.github.khopland.varde.extension.InternalTopic;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import org.jspecify.annotations.Nullable;

/** Start-up (topology freeze, schema, node registration, schedulers, extensions, workers) and graceful shutdown. */
final class EngineLifecycle {

    /** How long a forced shutdown waits for interrupted workers before it unregisters the node. */
    static final Duration FORCED_STOP_GRACE = Duration.ofSeconds(2);

    private final VardeEngine engine;
    /** Open while a {@link #close()} is running; replaced under {@code topicLifecycleLock}. */
    private volatile CountDownLatch closeFinished = new CountDownLatch(0);
    private volatile @Nullable Thread closingThread;

    EngineLifecycle(VardeEngine engine) {
        this.engine = engine;
    }

    int persistTopic(Connection conn, InternalTopic<?> reg) throws SQLException {
        TopicOptions opts = reg.options();
        return opts != null
            ? engine.protocol.ensureTopic(conn, reg.name(), opts)
            : engine.protocol.getOrCreateTopic(conn, reg.name());
    }

    void start() {
        engine.topicLifecycleLock.lock();
        try {
            if (!engine.started.compareAndSet(false, true)) {
                return;
            }
            engine.draining.set(false);
            engine.closed.set(false);
            engine.fenced.set(false);

            try {
                freezeTopology();

                OptionalInt poolMax = PoolInfo.maximumSize(engine.rawDataSource);
                if (poolMax.isPresent() && engine.maxDbInFlight > poolMax.getAsInt()) {
                    VardeEngine.log.warn("maxDbInFlight ({}) exceeds DataSource maximumPoolSize ({}); workers may queue on the connection pool",
                        engine.maxDbInFlight, poolMax.getAsInt());
                }

                if (engine.migrateSchema) {
                    SchemaMigrator.migrate(engine.rawDataSource, engine.schema);
                }

                List<InternalTopic<?>> startupRegs = List.copyOf(engine.registrations.values());
                // M-9: Anchor local lease watchdog BEFORE the registration transaction starts
                long regStartNanos = System.nanoTime();
                Map<String, Integer> startupTopicIds = new HashMap<>();
                long id = engine.tx.inTransaction(engine.dataSource, conn -> {
                    for (InternalTopic<?> reg : startupRegs) {
                        startupTopicIds.put(reg.name(), persistTopic(conn, reg));
                    }
                    return engine.processingEnabled ? engine.protocol.registerNode(conn, engine.nodeName, engine.nodeLease) : 0L;
                });
                engine.nodeId.set(id);
                // Only now: ids read or created by a transaction that rolled back must never be cached
                engine.topicIds.putAll(startupTopicIds);
                engine.lastHeartbeatOk.set(true);
                engine.lastHeartbeatAt.set(Instant.now());
                engine.lastHeartbeatSuccessNanos.set(engine.processingEnabled ? regStartNanos : 0L);

                this.engine.notifyScheduler = singleThreadScheduler("varde-notify-" + id, true);
                boolean shouldListen = engine.processingEnabled && engine.listenNotifications;
                this.engine.wakeUpBus = new WakeUpBus(
                    engine.rawDataSource,
                    id,
                    engine.listenNotifications,
                    shouldListen,
                    engine.notifyScheduler,
                    engine::wakeTopic,
                    engine::wakeTopicForGate,
                    engine::onListenEstablished,
                    WakeUpBus.DEFAULT_COALESCE_WINDOW,
                    engine.schema.notifyChannel()
                );
                this.engine.wakeUpBus.start();

                if (engine.processingEnabled) {
                    ScheduledExecutorService deadlines = singleThreadScheduler("varde-deadline-" + id, true);
                    this.engine.deadlineScheduler = deadlines;
                    var _ = deadlines.scheduleWithFixedDelay(engine.housekeeper::sweepDeadlines,
                        DeadlineGuard.SWEEP_INTERVAL_MILLIS, DeadlineGuard.SWEEP_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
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
                // Fixed rate: the lease is renewed every interval, not every interval plus the tick's own duration
                var _ = engine.heartbeatScheduler.scheduleAtFixedRate(engine.housekeeper::runHeartbeatTick, hbMs, hbMs, TimeUnit.MILLISECONDS);

                // Retention purges, node/error pruning, and optional index maintenance
                var _ = engine.maintenanceScheduler.scheduleWithFixedDelay(engine.housekeeper::runMaintenance, 1, 6, TimeUnit.HOURS);

                this.engine.housekeeperThread = Thread.ofVirtual().name("varde-housekeeper-" + id).start(engine.housekeeper::housekeepLoop);

                for (InternalTopic<?> reg : startupRegs) {
                    if (engine.enabledWorkerTopics.contains(reg.name())) {
                        int tid = Objects.requireNonNull(engine.topicIds.get(reg.name()));
                        startTopicWorker(tid, reg);
                    }
                }
            } catch (Throwable t) {
                // Nothing may claim or commit for this attempt any more. start() resets the flag when retried.
                engine.draining.set(true);
                for (TopicWorker<?> worker : engine.workersByTopicId.values()) {
                    worker.workerDraining.set(true);
                }
                if (engine.workerExecutor != null) {
                    engine.workerExecutor.shutdownNow();
                    awaitForcedStop(engine.workerExecutor);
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
                RuntimeException unregisterFailure = unregisterNode();
                if (unregisterFailure != null) {
                    t.addSuppressed(unregisterFailure);
                }
                engine.nodeId.set(-1L);
                engine.lastHeartbeatOk.set(false);
                engine.lastHeartbeatSuccessNanos.set(0L);
                engine.workersByTopicId.clear();
                engine.topicIds.clear();
                engine.registrations.clear();
                engine.enabledWorkerTopics.clear();
                engine.activeWorkerTopicOptions.clear();
                engine.includeTopicPatterns = List.of();
                engine.excludeTopicPatterns = List.of();
                // L7: Reset started flag if startup fails so caller can retry or inspect cleanly
                engine.started.set(false);
                throw t;
            }
        } finally {
            engine.topicLifecycleLock.unlock();
        }
    }

    private void freezeTopology() {
        Map<String, InternalTopic<?>> resolved = new LinkedHashMap<>();
        for (InternalTopic<?> pending : engine.pendingTopics.values()) {
            InternalTopic<?> built = engine.resolveOptions(pending);
            if (resolved.putIfAbsent(built.name(), built) != null) {
                throw new IllegalArgumentException("Duplicate topic registration: " + built.name());
            }
        }

        // Let companion extensions (e.g. VardeFeeds, VardeWorkflows) freeze their registries and add driver topics
        for (TopicExtension ext : engine.extensions) {
            ext.onBeforeStart(topic -> {
                Objects.requireNonNull(topic, "topic");
                InternalTopic<?> bound = engine.resolveOptions(topic);
                if (resolved.putIfAbsent(bound.name(), bound) != null) {
                    throw new IllegalArgumentException("Duplicate topic registration: " + bound.name());
                }
            });
        }

        // Apply and validate topic overrides (fail fast on typos / unknown topics)
        for (Map.Entry<String, List<UnaryOperator<TopicOptions>>> entry : engine.topicOverrides.entrySet()) {
            String name = entry.getKey();
            InternalTopic<?> existing = resolved.get(name);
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

        // Resolve and validate include/exclude topic routing patterns (fail fast on unmatched patterns)
        Set<String> allNames = resolved.keySet();
        engine.includeTopicPatterns = compileAndValidatePatterns("include", engine.includeTopicGlobs, allNames);
        engine.excludeTopicPatterns = compileAndValidatePatterns("exclude", engine.excludeTopicGlobs, allNames);

        engine.registrations.clear();
        engine.enabledWorkerTopics.clear();
        engine.activeWorkerTopicOptions.clear();
        engine.pushInterceptorsByTopic.clear();

        for (InternalTopic<?> reg : resolved.values()) {
            engine.registrations.put(reg.name(), reg);
            if (engine.isWorkerEnabled(reg)) {
                engine.enabledWorkerTopics.add(reg.name());
                TopicOptions opts = reg.options();
                if (opts != null) {
                    engine.activeWorkerTopicOptions.put(reg.name(), opts);
                }
            }
        }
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
        return List.copyOf(compiled);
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

    <T> void startTopicWorker(int topicId, InternalTopic<T> reg) {
        String topicName = reg.name();
        PayloadCodec<T> codec = engine.pushes.resolveCodec(topicName, reg.payloadType());
        TopicOptions options = Objects.requireNonNull(reg.options(), "Worker topic requires TopicOptions");

        List<ClaimGate> claimGates = new ArrayList<>();
        List<TaskInterceptor> taskInterceptors = new ArrayList<>();
        List<BatchInterceptor> batchInterceptors = new ArrayList<>();
        List<BatchContextRegistration<?>> extensionBatchContexts = new ArrayList<>();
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
            BatchContextRegistration<?> bc = ext.batchContext(topicName, options);
            if (bc != null) {
                extensionBatchContexts.add(bc);
            }
        }

        List<BatchContextRegistration<?>> matchingContexts = new ArrayList<>();
        Map<Class<?>, String> boundBy = new HashMap<>();
        for (BatchContextRegistration<?> ctxReg : engine.batchContexts) {
            if (!ctxReg.appliesTo(topicName, options)) {
                continue;
            }
            bindBatchContext(ctxReg, topicName, boundBy, matchingContexts);
        }
        for (BatchContextRegistration<?> ctxReg : extensionBatchContexts) {
            if (!ctxReg.appliesTo(topicName, options)) {
                continue;
            }
            bindBatchContext(ctxReg, topicName, boundBy, matchingContexts);
        }
        if (reg.batchHandler() instanceof Pipeline<T> pipeline) {
            for (BatchContextRegistration<?> ctxReg : pipeline.localContexts()) {
                bindBatchContext(ctxReg, topicName, boundBy, matchingContexts);
            }
            for (Class<?> required : pipeline.requiredContexts()) {
                if (!boundBy.containsKey(required)) {
                    throw new IllegalStateException(
                        "The pipeline on topic '" + topicName + "' uses " + required.getName()
                            + ", but no BatchContextRegistration provides it for this topic");
                }
            }
        }

        TaskHandler<T> effectiveSingle = wrapSingleHandler(reg.singleHandler(), taskInterceptors);
        BatchHandler<T> effectiveBatch = wrapBatchHandler(reg.batchHandler(), batchInterceptors);
        TopicWorker<T> worker = new TopicWorker<>(
            engine,
            topicId,
            topicName,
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

    private static void bindBatchContext(
        BatchContextRegistration<?> ctxReg,
        String topicName,
        Map<Class<?>, String> boundBy,
        List<BatchContextRegistration<?>> matchingContexts
    ) {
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

    @SuppressWarnings({"unchecked", "rawtypes"})
    static <T> @Nullable TaskHandler<T> wrapSingleHandler(
        @Nullable TaskHandler<T> handler,
        List<TaskInterceptor> interceptors
    ) {
        if (handler == null || interceptors.isEmpty()) {
            return handler;
        }
        TaskHandler current = handler;
        for (int i = interceptors.size() - 1; i >= 0; i--) {
            TaskInterceptor interceptor = interceptors.get(i);
            TaskHandler next = current;
            current = task -> interceptor.intercept(task, new TaskInterceptor.Invocation() {
                @Override
                public Decision proceed() throws Exception {
                    return next.handle(task);
                }

                @Override
                public Decision proceed(Task<?> replacement) throws Exception {
                    Objects.requireNonNull(replacement, "replacement");
                    if (replacement.id() != task.id() || !replacement.topic().equals(task.topic())) {
                        throw new IllegalArgumentException(
                            "TaskInterceptor must preserve task id and topic ("
                                + task.topic() + "#" + task.id() + " -> "
                                + replacement.topic() + "#" + replacement.id() + ")");
                    }
                    return next.handle(replacement);
                }
            });
        }
        return current;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    static <T> @Nullable BatchHandler<T> wrapBatchHandler(
        @Nullable BatchHandler<T> handler,
        List<BatchInterceptor> interceptors
    ) {
        if (handler == null || interceptors.isEmpty()) {
            return handler;
        }
        BatchHandler current = handler;
        for (int i = interceptors.size() - 1; i >= 0; i--) {
            BatchInterceptor interceptor = interceptors.get(i);
            BatchHandler next = current;
            current = batch -> interceptor.intercept(batch, new BatchInterceptor.Invocation() {
                @Override
                public Map<Long, Decision> proceed() throws Exception {
                    return next.handle(batch);
                }

                @Override
                public Map<Long, Decision> proceed(List<? extends Task<?>> replacement) throws Exception {
                    Objects.requireNonNull(replacement, "replacement");
                    if (replacement.size() != batch.size()) {
                        throw new IllegalArgumentException(
                            "BatchInterceptor must preserve batch size ("
                                + batch.size() + " -> " + replacement.size() + ")");
                    }
                    for (int j = 0; j < batch.size(); j++) {
                        Task<?> orig = (Task<?>) batch.get(j);
                        Task<?> rep = Objects.requireNonNull(replacement.get(j), "replacement task at index " + j);
                        if (rep.id() != orig.id() || !rep.topic().equals(orig.topic())) {
                            throw new IllegalArgumentException(
                                "BatchInterceptor must preserve task identity and order at index " + j + " ("
                                    + orig.topic() + "#" + orig.id() + " -> "
                                    + rep.topic() + "#" + rep.id() + ")");
                        }
                    }
                    return next.handle(List.copyOf(replacement));
                }
            });
        }
        return current;
    }

    /**
     * Drains and shuts down once. A concurrent caller waits until that shutdown has finished, so whoever calls
     * {@code close()} may tear down the {@code DataSource} when it returns. The wait ends early when the caller
     * is interrupted, which is also how a handler that closes its own engine gets out of a forced shutdown.
     */
    void close() {
        CountDownLatch finished;
        boolean first;
        engine.topicLifecycleLock.lock();
        try {
            first = engine.draining.compareAndSet(false, true);
            if (first) {
                closeFinished = new CountDownLatch(1);
                closingThread = Thread.currentThread();
            }
            finished = closeFinished;
        } finally {
            engine.topicLifecycleLock.unlock();
        }
        if (!first) {
            // An extension's onClose() may call close() on the thread that is closing: never wait for oneself
            if (!Thread.currentThread().equals(closingThread)) {
                try {
                    finished.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return;
        }
        try {
            shutdown();
        } finally {
            closingThread = null;
            finished.countDown();
        }
    }

    private void shutdown() {
        // H3: Phase 1 of graceful shutdown — stop claiming new tasks, keep heartbeats & commits alive while draining!
        engine.wakeAllTopicsForGate();
        engine.wakeHousekeeper();

        if (engine.workerExecutor != null) {
            engine.workerExecutor.shutdown();
            try {
                if (!engine.workerExecutor.awaitTermination(engine.shutdownDrainTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    engine.forceShutdown.set(true);
                    engine.workerExecutor.shutdownNow();
                    awaitForcedStop(engine.workerExecutor);
                }
            } catch (InterruptedException e) {
                engine.forceShutdown.set(true);
                engine.workerExecutor.shutdownNow();
                awaitForcedStop(engine.workerExecutor);
                Thread.currentThread().interrupt();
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

        RuntimeException unregisterFailure = unregisterNode();
        if (unregisterFailure != null) {
            VardeEngine.log.debug("Failed to unregister node {} on shutdown: {}", engine.nodeId.get(), unregisterFailure.getMessage());
        }
    }

    /** Gives interrupted workers a moment to commit what their handlers decided, or to hand their tasks back. */
    private static void awaitForcedStop(ExecutorService executor) {
        boolean interrupted = Thread.interrupted();
        try {
            if (!executor.awaitTermination(FORCED_STOP_GRACE.toMillis(), TimeUnit.MILLISECONDS)) {
                VardeEngine.log.warn("Some handlers ignored the interrupt of a forced shutdown; their tasks are requeued");
            }
        } catch (InterruptedException e) {
            interrupted = true;
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Marks this node stopped and returns its claimed tasks to the queue. Waits for a heartbeat tick that is
     * still running, so the tick never finds its own node stopped and reports a healthy shutdown as fencing.
     * Returns the failure, if any: the lease then simply runs out.
     */
    private @Nullable RuntimeException unregisterNode() {
        long id = engine.nodeId.get();
        if (id <= 0 || engine.fenced.get()) {
            return null;
        }
        engine.heartbeatLock.lock();
        try {
            PostgresProtocol.TopicEffect effect = engine.tx.inTransactionDirect(
                engine.heartbeatDataSource, conn -> engine.protocol.unregisterNodeWithWoken(conn, id));
            if (!effect.topicIds().isEmpty()) {
                engine.announceTopics(effect.topicIds());
            }
            return null;
        } catch (RuntimeException e) {
            return e;
        } finally {
            engine.heartbeatLock.unlock();
        }
    }

    private static ScheduledExecutorService singleThreadScheduler(String name, boolean removeOnCancel) {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, r ->
            Thread.ofPlatform().daemon(true).name(name).unstarted(r));
        executor.setRemoveOnCancelPolicy(removeOnCancel);
        return executor;
    }
}
