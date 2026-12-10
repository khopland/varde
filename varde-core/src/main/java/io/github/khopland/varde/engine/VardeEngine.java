package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.sql.DataSource;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.PayloadCodecs;
import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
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

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Core Varde runtime engine: virtual-thread workers, isolated heartbeat loop, strict DB semaphore
 * discipline, event-driven housekeeper, and post-commit wake-ups.
 */
public final class VardeEngine implements Varde {

    private static final Logger log = LoggerFactory.getLogger(VardeEngine.class);

    private final DataSource dataSource;
    private final DataSource heartbeatDataSource;
    private final String nodeName;
    private final boolean migrateSchema;
    private final boolean managePartitions;
    private final boolean listenNotifications;
    private final Duration heartbeatInterval;
    private final Duration nodeLease;
    private final Duration shutdownDrainTimeout;
    private final Semaphore dbInFlight;
    private final TransactionBinding transactionBinding;
    private final VardeObserver observer;
    private final PayloadCodecs codecs;
    private final PostgresProtocol protocol;
    private final List<TopicRegistration<?>> registrations;

    private final Map<String, Short> topicIds = new ConcurrentHashMap<>();
    private final Map<Short, TopicWorker<?>> workersByTopicId = new ConcurrentHashMap<>();
    private final Map<Long, ActiveTaskHandle<?>> activeTasks = new ConcurrentHashMap<>();
    private final Map<Long, PostgresProtocol.ProgressUpdate> pendingProgress = new ConcurrentHashMap<>();

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean stopping = new AtomicBoolean();
    private final AtomicBoolean fenced = new AtomicBoolean();
    private final AtomicBoolean lastHeartbeatOk = new AtomicBoolean();
    private final AtomicReference<@Nullable Instant> lastHeartbeatAt = new AtomicReference<>();
    private final AtomicLong nodeId = new AtomicLong(-1);

    private final ReentrantLock housekeepLock = new ReentrantLock();
    private final Condition housekeepWake = housekeepLock.newCondition();
    private final AtomicLong housekeepEpoch = new AtomicLong();

    private @Nullable ScheduledExecutorService systemScheduler;
    private @Nullable ExecutorService workerExecutor;
    private @Nullable WakeUpBus wakeUpBus;
    private @Nullable Thread housekeeperThread;

    public VardeEngine(
        DataSource dataSource,
        DataSource heartbeatDataSource,
        String nodeName,
        boolean migrateSchema,
        boolean managePartitions,
        boolean listenNotifications,
        Duration heartbeatInterval,
        Duration nodeLease,
        Duration shutdownDrainTimeout,
        int maxDbInFlight,
        TransactionBinding transactionBinding,
        Supplier<Duration> clockOffsetSupplier,
        VardeObserver observer,
        PayloadCodecs codecs,
        List<TopicRegistration<?>> registrations
    ) {
        this.dataSource = dataSource;
        this.heartbeatDataSource = heartbeatDataSource;
        this.nodeName = nodeName;
        this.migrateSchema = migrateSchema;
        this.managePartitions = managePartitions;
        this.listenNotifications = listenNotifications;
        this.heartbeatInterval = heartbeatInterval;
        this.nodeLease = nodeLease;
        this.shutdownDrainTimeout = shutdownDrainTimeout;
        this.dbInFlight = new Semaphore(maxDbInFlight);
        this.transactionBinding = transactionBinding;
        this.observer = observer;
        this.codecs = codecs;
        this.protocol = new PostgresProtocol(clockOffsetSupplier);
        this.registrations = registrations;
    }

    @Override
    public void start() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        stopping.set(false);
        fenced.set(false);

        if (migrateSchema) {
            SchemaMigrator.migrate(dataSource);
        }

        // Register topics & node in one startup pass
        long id = inTransaction(dataSource, conn -> {
            if (managePartitions) {
                protocol.ensurePartitions(conn);
            }
            for (TopicRegistration<?> reg : registrations) {
                short tid = protocol.ensureTopic(conn, reg.ref().name(), reg.options());
                topicIds.put(reg.ref().name(), tid);
            }
            return protocol.registerNode(conn, nodeName, nodeLease);
        });
        nodeId.set(id);
        lastHeartbeatOk.set(true);
        lastHeartbeatAt.set(Instant.now());

        this.systemScheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = Thread.ofPlatform().daemon(true).name("varde-sys-" + id).unstarted(r);
            return t;
        });
        this.workerExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.wakeUpBus = new WakeUpBus(dataSource, id, listenNotifications, systemScheduler, this::wakeTopic);
        this.wakeUpBus.start();

        // Dedicated heartbeat loop (uses isolated heartbeatDataSource when provided)
        long hbMs = heartbeatInterval.toMillis();
        var _ = systemScheduler.scheduleWithFixedDelay(this::runHeartbeatTick, hbMs, hbMs, TimeUnit.MILLISECONDS);

        if (managePartitions) {
            var _ = systemScheduler.scheduleWithFixedDelay(this::runPartitionMaintenance, 1, 6, TimeUnit.HOURS);
        }

        // Event-driven housekeeper
        this.housekeeperThread = Thread.ofVirtual().name("varde-housekeeper-" + id).start(this::housekeepLoop);

        // Start virtual-thread topic workers
        for (TopicRegistration<?> reg : registrations) {
            if (reg.hasWorker()) {
                short tid = Objects.requireNonNull(topicIds.get(reg.ref().name()));
                startTopicWorker(tid, reg);
            }
        }
    }

    private <T> void startTopicWorker(short topicId, TopicRegistration<T> reg) {
        PayloadCodec<T> codec = resolveCodec(reg.ref().payloadType());
        TopicWorker<T> worker = new TopicWorker<>(topicId, reg.ref(), reg.options(), reg.singleHandler(), reg.batchHandler(), codec);
        workersByTopicId.put(topicId, worker);
        worker.start();
    }

    @Override
    public boolean isRunning() {
        return started.get() && !stopping.get() && !fenced.get();
    }

    @Override
    public boolean isHealthy() {
        return isRunning() && lastHeartbeatOk.get();
    }

    @Override
    public VardeHealth health() {
        boolean running = isRunning();
        boolean isFenced = fenced.get();
        boolean hbOk = lastHeartbeatOk.get();
        Instant hbAt = lastHeartbeatAt.get();
        long id = nodeId.get();
        if (!running || isFenced || !hbOk) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFenced, hbOk, hbAt, List.of(), List.of());
        }
        try {
            return inTransaction(dataSource, conn -> {
                List<String> missing = protocol.findMissingUpcomingPartitions(conn, 2);
                List<String> drifts = protocol.findTopicConfigDrifts(conn, registrations);
                VardeHealth.Status status = (missing.isEmpty() && drifts.isEmpty())
                    ? VardeHealth.Status.UP
                    : VardeHealth.Status.DEGRADED;
                return new VardeHealth(status, id, true, false, true, hbAt, missing, drifts);
            });
        } catch (RuntimeException e) {
            return new VardeHealth(VardeHealth.Status.DOWN, id, running, isFenced, false, hbAt, List.of(), List.of());
        }
    }

    /** Returns the names of topics registered on this node (useful for gauge registration). */
    public List<String> registeredTopicNames() {
        List<String> names = new ArrayList<>(registrations.size());
        for (TopicRegistration<?> reg : registrations) {
            names.add(reg.ref().name());
        }
        return List.copyOf(names);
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
        Optional<TransactionBinding.ActiveTransaction> activeTx = transactionBinding.current();
        if (activeTx.isPresent()) {
            TransactionBinding.ActiveTransaction tx = activeTx.get();
            Connection conn = tx.connection().orElseThrow(() ->
                new VardeException("Active transaction is not bound to Varde's DataSource"));
            PushOutcome outcome = pushOnConnection(conn, drafts);
            tx.afterCommit(() -> notifyAfterPush(outcome));
            return outcome.results();
        }
        PushOutcome outcome = inTransaction(dataSource, conn -> pushOnConnection(conn, drafts));
        notifyAfterPush(outcome);
        return outcome.results();
    }

    @Override
    public Pusher on(Connection connection) {
        Objects.requireNonNull(connection, "connection");
        return new Pusher() {
            @Override
            public <T> PushResult push(TaskDraft<T> draft) {
                return pushAll(List.of(draft)).getFirst();
            }

            @Override
            public <T> List<PushResult> pushAll(List<TaskDraft<T>> drafts) {
                if (drafts.isEmpty()) {
                    return List.of();
                }
                return pushOnConnection(connection, drafts).results();
            }
        };
    }

    @Override
    public VardeAdmin admin() {
        return new AdminImpl();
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
        PostgresProtocol.HousekeepResult res = inTransaction(dataSource, conn -> protocol.promoteAndExpire(conn, 500));
        if (res.promoted() > 0 || res.requeued() > 0) {
            wakeAllTopics();
        }
        return res.promoted() + res.expiredTtl() + res.requeued();
    }

    /** Returns the registered node id, or -1 if not started. */
    public long nodeId() {
        return nodeId.get();
    }

    @Override
    public void close() {
        if (!stopping.compareAndSet(false, true)) {
            return;
        }
        wakeAllTopics();
        wakeHousekeeper();

        if (wakeUpBus != null) {
            wakeUpBus.close();
        }
        if (systemScheduler != null) {
            systemScheduler.shutdownNow();
        }
        if (housekeeperThread != null) {
            housekeeperThread.interrupt();
        }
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

        long id = nodeId.get();
        if (id > 0 && !fenced.get()) {
            try {
                inTransaction(heartbeatDataSource, conn -> protocol.unregisterNode(conn, id));
            } catch (RuntimeException e) {
                log.debug("Failed to unregister node {} on shutdown: {}", id, e.getMessage());
            }
        }
    }

    // -----------------------------------------------------------------------
    // Push encoding & post-commit wake-up
    // -----------------------------------------------------------------------
    private <T> PushOutcome pushOnConnection(Connection conn, List<TaskDraft<T>> drafts) {
        TopicRef<T> topic = drafts.getFirst().topic();
        for (int i = 1; i < drafts.size(); i++) {
            if (!drafts.get(i).topic().name().equals(topic.name())) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        PayloadCodec<T> codec = resolveCodec(topic.payloadType());
        try {
            short topicId = resolveOrCreateTopicId(conn, topic.name());
            Instant dbNow = null;
            boolean hasReady = false;
            boolean hasScheduled = false;
            List<PostgresProtocol.EncodedPush> encoded = new ArrayList<>(drafts.size());

            for (TaskDraft<T> draft : drafts) {
                Instant runAt = draft.runAt();
                if (draft.delay() != null && !draft.delay().isZero()) {
                    if (dbNow == null) {
                        dbNow = protocol.dbNow(conn);
                    }
                    runAt = dbNow.plus(draft.delay());
                }
                Instant expiresAt = null;
                if (draft.ttl() != null) {
                    if (dbNow == null) {
                        dbNow = protocol.dbNow(conn);
                    }
                    expiresAt = dbNow.plus(draft.ttl());
                }
                if (runAt == null) {
                    hasReady = true;
                } else {
                    hasScheduled = true;
                }
                byte[] bytes = draft.payload() != null ? codec.encode(draft.payload()) : null;
                Map<String, String> capturedMeta = observer.captureSystemMeta(topic.name());
                encoded.add(new PostgresProtocol.EncodedPush(
                    draft.identifier(),
                    codec.contentType(),
                    bytes,
                    HeadersJson.encode(draft.headers()),
                    HeadersJson.encode(capturedMeta),
                    draft.insertion() == Insertion.COALESCE,
                    draft.priority(),
                    draft.groupKey(),
                    draft.dedupKey(),
                    runAt,
                    expiresAt
                ));
            }

            List<PushResult> results = protocol.pushBatch(conn, topicId, encoded);
            for (PushResult r : results) {
                observer.onPush(topic.name(), r.status());
            }
            return new PushOutcome(topicId, results, hasReady, hasScheduled);
        } catch (SQLException e) {
            throw new VardeException("Failed to push tasks to topic " + topic.name(), e);
        }
    }

    private void notifyAfterPush(PushOutcome outcome) {
        if (outcome.hasReady() && wakeUpBus != null) {
            wakeUpBus.announceReady(outcome.topicId());
        } else if (outcome.hasReady()) {
            wakeTopic(outcome.topicId());
        }
        if (outcome.hasScheduled()) {
            wakeHousekeeper();
        }
    }

    private short resolveOrCreateTopicId(Connection conn, String topicName) throws SQLException {
        Short cached = topicIds.get(topicName);
        if (cached != null) {
            return cached;
        }
        Short existing = protocol.findTopicId(conn, topicName);
        short id = existing != null ? existing : protocol.ensureTopic(conn, topicName, TopicOptions.defaults());
        topicIds.put(topicName, id);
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
    // Heartbeat & fencing (isolated pool, 1-RT _node_tick)
    // -----------------------------------------------------------------------
    private void runHeartbeatTick() {
        if (stopping.get() || fenced.get()) {
            return;
        }
        long id = nodeId.get();
        if (id <= 0) {
            return;
        }
        List<PostgresProtocol.ProgressUpdate> batch = drainProgressUpdates();
        long startNanos = System.nanoTime();
        try {
            PostgresProtocol.TickResult tick = inTransactionDirect(
                heartbeatDataSource,
                conn -> protocol.nodeTick(conn, id, nodeLease, batch)
            );
            Duration elapsed = Duration.ofNanos(System.nanoTime() - startNanos);
            observer.onHeartbeat(tick.alive(), elapsed);
            if (!tick.alive()) {
                fenced.set(true);
                lastHeartbeatOk.set(false);
                log.error("Varde node {} lease expired or was stopped — node is now FENCED", id);
                wakeAllTopics();
                return;
            }
            lastHeartbeatOk.set(true);
            lastHeartbeatAt.set(Instant.now());
            for (Long cancelledId : tick.cancelRequestedIds()) {
                ActiveTaskHandle<?> handle = activeTasks.get(cancelledId);
                if (handle != null) {
                    handle.markCancelRequested();
                }
            }
        } catch (RuntimeException e) {
            lastHeartbeatOk.set(false);
            observer.onHeartbeat(false, Duration.ofNanos(System.nanoTime() - startNanos));
            log.warn("Varde heartbeat tick failed for node {}: {}", id, e.getMessage());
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
        while (!stopping.get() && !fenced.get()) {
            long sleepMs = 30_000L;
            try {
                PostgresProtocol.HousekeepResult res = inTransaction(
                    dataSource,
                    conn -> protocol.promoteAndExpire(conn, 500)
                );
                if (res.promoted() > 0 || res.expiredTtl() > 0 || res.requeued() > 0) {
                    observer.onHousekeep(res.promoted(), res.expiredTtl(), res.requeued());
                }
                if (res.promoted() > 0 || res.requeued() > 0) {
                    wakeAllTopics();
                }
                if (res.promoted() >= 500 || res.expiredTtl() >= 500 || res.requeued() >= 500) {
                    continue; // more backlog immediately ready
                }
                if (res.nextWakeAt() != null) {
                    Instant now = inTransaction(dataSource, protocol::dbNow);
                    long delta = Duration.between(now, res.nextWakeAt()).toMillis();
                    sleepMs = Math.clamp(delta, 25L, 30_000L);
                }
            } catch (RuntimeException e) {
                if (!stopping.get()) {
                    log.warn("Housekeeper cycle failed: {}", e.getMessage());
                    sleepMs = 1_000L;
                }
            }

            long seen = housekeepEpoch.get();
            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(sleepMs);
            housekeepLock.lock();
            try {
                while (remainingNanos > 0 && housekeepEpoch.get() == seen && !stopping.get() && !fenced.get()) {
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
        List<PostgresProtocol.ExpiredPartition> expired = inTransaction(
            dataSource,
            conn -> protocol.findExpiredPartitions(conn, maxRetentionDays())
        );
        int dropped = 0;
        if (!expired.isEmpty()) {
            try (Connection conn = dataSource.getConnection()) {
                boolean prevAuto = conn.getAutoCommit();
                conn.setAutoCommit(true);
                try {
                    for (PostgresProtocol.ExpiredPartition part : expired) {
                        protocol.detachAndDropPartitionConcurrently(conn, part);
                        dropped++;
                    }
                } finally {
                    conn.setAutoCommit(prevAuto);
                }
            } catch (SQLException e) {
                throw new VardeException("Failed to detach expired partitions", e);
            }
        }
        return dropped;
    }

    private void runPartitionMaintenance() {
        if (stopping.get() || fenced.get()) {
            return;
        }
        try {
            maintainPartitionsOnce();
        } catch (RuntimeException e) {
            log.warn("Partition maintenance failed: {}", e.getMessage());
        }
    }

    private int maxRetentionDays() {
        int max = 7;
        for (TopicRegistration<?> reg : registrations) {
            max = Math.max(max, reg.options().succeededRetentionDays());
        }
        return max;
    }

    private void wakeTopic(short topicId) {
        TopicWorker<?> worker = workersByTopicId.get(topicId);
        if (worker != null) {
            worker.wake();
        }
    }

    private void wakeAllTopics() {
        for (TopicWorker<?> worker : workersByTopicId.values()) {
            worker.wake();
        }
    }

    // -----------------------------------------------------------------------
    // Transaction helpers with strict dbInFlight semaphore discipline
    // -----------------------------------------------------------------------
    /**
     * Retries transient Postgres errors with bounded exponential backoff, releasing {@code dbInFlight}
     * before sleeping and aborting immediately if the node becomes fenced or stopping.
     */
    private <R> R inTransactionRetrying(DataSource ds, SqlWork<R> work) {
        long backoffMs = 25L;
        for (int attempt = 1; ; attempt++) {
            if (fenced.get() || stopping.get()) {
                throw new VardeException("Aborted DB retry because node is fenced or stopping");
            }
            try {
                return inTransaction(ds, work);
            } catch (VardeException e) {
                if (attempt >= 4 || !TransientSql.isTransient(e) || fenced.get() || stopping.get()) {
                    throw e;
                }
                log.debug("Transient DB error on attempt {}, backing off {}ms: {}", attempt, backoffMs, e.getMessage());
                sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 500L);
            }
        }
    }

    private void inTransactionVoidRetrying(DataSource ds, SqlAction action) {
        inTransactionRetrying(ds, conn -> {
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

    private <R> R inTransactionDirect(DataSource ds, SqlWork<R> work) {
        try (Connection conn = ds.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                R result = work.run(conn);
                conn.commit();
                return result;
            } catch (SQLException e) {
                try {
                    conn.rollback();
                } catch (SQLException suppressed) {
                    e.addSuppressed(suppressed);
                }
                throw e;
            } finally {
                conn.setAutoCommit(prevAuto);
            }
        } catch (SQLException e) {
            throw new VardeException("Database transaction failed: " + e.getMessage(), e);
        }
    }

    @FunctionalInterface
    private interface SqlWork<R> {
        R run(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    private interface SqlAction {
        void run(Connection conn) throws SQLException;
    }

    private record PushOutcome(short topicId, List<PushResult> results, boolean hasReady, boolean hasScheduled) {}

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
        private final AtomicInteger shardCursor = new AtomicInteger();
        private final ReentrantLock wakeLock = new ReentrantLock();
        private final Condition wakeCond = wakeLock.newCondition();

        TopicWorker(
            short topicId,
            TopicRef<T> topicRef,
            TopicOptions options,
            @Nullable TaskHandler<T> singleHandler,
            @Nullable BatchHandler<T> batchHandler,
            PayloadCodec<T> codec
        ) {
            this.topicId = topicId;
            this.topicRef = topicRef;
            this.options = options;
            this.singleHandler = singleHandler;
            this.batchHandler = batchHandler;
            this.codec = codec;
        }

        void start() {
            ExecutorService exec = Objects.requireNonNull(workerExecutor);
            for (int i = 0; i < options.concurrency(); i++) {
                final int slot = i;
                var _ = exec.submit(() -> workerLoop(slot));
            }
        }

        void wake() {
            wakeEpoch.incrementAndGet();
            wakeLock.lock();
            try {
                wakeCond.signalAll();
            } finally {
                wakeLock.unlock();
            }
        }

        private void workerLoop(int slot) {
            Thread.currentThread().setName("varde-" + topicRef.name() + "-" + slot);
            List<PostgresProtocol.ClaimedRow> prefetched = List.of();
            while (!stopping.get() && !fenced.get()) {
                try {
                    List<PostgresProtocol.ClaimedRow> rows;
                    if (!prefetched.isEmpty()) {
                        rows = prefetched;
                        prefetched = List.of();
                    } else {
                        int shard = shardCursor.getAndIncrement() & 63;
                        rows = inTransactionRetrying(
                            dataSource,
                            conn -> protocol.claim(conn, topicId, nodeId.get(), options.batchSize(), shard)
                        );
                    }

                    if (rows.isEmpty()) {
                        awaitWake(options.pollInterval().toMillis());
                        continue;
                    }

                    prefetched = executeAndFinish(rows);
                } catch (RuntimeException e) {
                    if (stopping.get() || fenced.get()) {
                        return;
                    }
                    log.warn("Worker loop error on topic {}: {}", topicRef.name(), e.getMessage());
                    sleepQuietly(Math.min(options.pollInterval().toMillis(), 500L));
                }
            }
        }

        private List<PostgresProtocol.ClaimedRow> executeAndFinish(List<PostgresProtocol.ClaimedRow> rows) {
            observer.onClaim(topicRef.name(), rows.size());
            List<ActiveTaskHandle<T>> handles = new ArrayList<>(rows.size());
            List<Task<T>> publicTasks = new ArrayList<>(rows.size());
            Map<Long, Decision> decodeFailures = new LinkedHashMap<>();

            for (PostgresProtocol.ClaimedRow row : rows) {
                try {
                    T payload = row.payload() != null ? codec.decode(row.payload()) : null;
                    ActiveTaskHandle<T> handle = new ActiveTaskHandle<>(row, topicRef.name(), payload);
                    handles.add(handle);
                    publicTasks.add(handle);
                    activeTasks.put(row.taskId(), handle);
                } catch (RuntimeException e) {
                    decodeFailures.put(row.taskId(), Decision.deadLetter(e));
                }
            }

            Map<Long, Decision> decisions = new LinkedHashMap<>(decodeFailures);
            Map<Long, Duration> durations = new LinkedHashMap<>(rows.size());
            if (!publicTasks.isEmpty()) {
                try {
                    if (singleHandler != null) {
                        for (ActiveTaskHandle<T> handle : handles) {
                            long t0 = System.nanoTime();
                            try (VardeObserver.Scope _ = observer.openExecutionScope(handle, handle.systemMeta())) {
                                Decision d = Objects.requireNonNull(singleHandler.handle(handle), "handler returned null Decision");
                                decisions.put(handle.id(), d);
                            } catch (Exception e) {
                                decisions.put(handle.id(), Decision.retry(e));
                            } finally {
                                durations.put(handle.id(), Duration.ofNanos(System.nanoTime() - t0));
                            }
                        }
                    } else if (batchHandler != null) {
                        long t0 = System.nanoTime();
                        VardeObserver.Scope scope = handles.size() == 1
                            ? observer.openExecutionScope(handles.getFirst(), handles.getFirst().systemMeta())
                            : VardeObserver.Scope.NOOP;
                        try (scope) {
                            Map<Long, Decision> returned = batchHandler.handle(Collections.unmodifiableList(publicTasks));
                            for (ActiveTaskHandle<T> h : handles) {
                                Decision d = returned.get(h.id());
                                decisions.put(h.id(), d != null ? d : Decision.success());
                            }
                        } catch (Exception e) {
                            for (ActiveTaskHandle<T> h : handles) {
                                decisions.putIfAbsent(h.id(), Decision.retry(e));
                            }
                        } finally {
                            Duration batchDur = Duration.ofNanos(System.nanoTime() - t0);
                            for (ActiveTaskHandle<T> h : handles) {
                                durations.put(h.id(), batchDur);
                            }
                        }
                    }
                } finally {
                    for (ActiveTaskHandle<T> h : handles) {
                        activeTasks.remove(h.id());
                    }
                }
            }

            // If fenced while executing, drop immediately — do NOT hammer an unreachable DB
            if (fenced.get()) {
                return List.of();
            }

            for (PostgresProtocol.ClaimedRow row : rows) {
                Decision d = decisions.getOrDefault(row.taskId(), Decision.success());
                Duration dur = durations.getOrDefault(row.taskId(), Duration.ZERO);
                switch (d) {
                    case Decision.Success _ -> observer.onComplete(topicRef.name(), dur);
                    case Decision.Retry _ -> observer.onRetry(topicRef.name(), dur);
                    case Decision.DeadLetter _ -> observer.onDeadLetter(topicRef.name(), dur);
                    case Decision.Later _ -> observer.onLater(topicRef.name(), dur);
                }
            }

            return commitDecisions(rows, handles, decisions);
        }

        private List<PostgresProtocol.ClaimedRow> commitDecisions(
            List<PostgresProtocol.ClaimedRow> rows,
            List<ActiveTaskHandle<T>> handles,
            Map<Long, Decision> decisions
        ) {
            List<PostgresProtocol.ClaimedRow> succeeded = new ArrayList<>();
            List<CommitHook> hooks = new ArrayList<>();
            List<FailedItem> failed = new ArrayList<>();
            List<LaterItem> later = new ArrayList<>();

            Map<Long, ActiveTaskHandle<T>> handleById = new LinkedHashMap<>(handles.size());
            for (ActiveTaskHandle<T> h : handles) {
                handleById.put(h.id(), h);
            }

            for (PostgresProtocol.ClaimedRow row : rows) {
                Decision d = decisions.getOrDefault(row.taskId(), Decision.success());
                switch (d) {
                    case Decision.Success _ -> {
                        succeeded.add(row);
                        ActiveTaskHandle<T> h = handleById.get(row.taskId());
                        if (h != null) {
                            hooks.addAll(h.commitHooks());
                        }
                    }
                    case Decision.Retry r -> failed.add(new FailedItem(
                        row.taskId(),
                        row.claimToken(),
                        (short) (r.counted() ? 0 : 1),
                        formatError(r.cause()),
                        r.retryAfter() != null ? r.retryAfter().toMillis() : null
                    ));
                    case Decision.DeadLetter dl -> failed.add(new FailedItem(
                        row.taskId(),
                        row.claimToken(),
                        (short) 2,
                        formatError(dl.cause()),
                        null
                    ));
                    case Decision.Later l -> later.add(new LaterItem(row.taskId(), row.claimToken(), l.delay()));
                }
            }

            // E1 fast path: full succeeded batch with no commit hooks & not stopping -> complete_and_claim in 1 RT!
            if (succeeded.size() == rows.size()
                && hooks.isEmpty()
                && rows.size() == options.batchSize()
                && !stopping.get()
                && !fenced.get()) {
                long[] ids = new long[succeeded.size()];
                int[] claims = new int[succeeded.size()];
                for (int i = 0; i < succeeded.size(); i++) {
                    ids[i] = succeeded.get(i).taskId();
                    claims[i] = succeeded.get(i).claimToken();
                }
                int nextShard = shardCursor.getAndIncrement() & 63;
                try {
                    return inTransactionRetrying(dataSource, conn ->
                        protocol.completeAndClaim(conn, nodeId.get(), ids, claims, topicId, options.batchSize(), nextShard));
                } catch (VardeException e) {
                    if (isFencedSqlError(e)) {
                        log.warn("Completion fenced on topic {} — rolled back complete_and_claim", topicRef.name());
                        return List.of();
                    }
                    throw e;
                }
            }

            // General atomic completion transaction (including CommitHooks)
            inTransactionVoidRetrying(dataSource, conn -> {
                if (!succeeded.isEmpty()) {
                    long[] ids = new long[succeeded.size()];
                    int[] claims = new int[succeeded.size()];
                    for (int i = 0; i < succeeded.size(); i++) {
                        ids[i] = succeeded.get(i).taskId();
                        claims[i] = succeeded.get(i).claimToken();
                    }
                    int completed = protocol.completeBatch(conn, nodeId.get(), ids, claims);
                    if (completed < succeeded.size()) {
                        // Fenced completion: rollback CommitHooks as well!
                        throw new SQLException("Fenced completion on topic " + topicRef.name(), PostgresProtocol.SQLSTATE_FENCED);
                    }
                    for (CommitHook hook : hooks) {
                        hook.onCommit(conn);
                    }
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
                    protocol.failBatch(conn, nodeId.get(), ids, claims, kinds, errs, retryMs);
                }

                if (!later.isEmpty()) {
                    Instant now = protocol.dbNow(conn);
                    int n = later.size();
                    long[] ids = new long[n];
                    int[] claims = new int[n];
                    Instant[] runAts = new Instant[n];
                    for (int i = 0; i < n; i++) {
                        LaterItem l = later.get(i);
                        ids[i] = l.taskId();
                        claims[i] = l.claimToken();
                        runAts[i] = now.plus(l.delay());
                    }
                    protocol.laterBatch(conn, nodeId.get(), ids, claims, runAts);
                }
            });

            if (!failed.isEmpty() || !later.isEmpty()) {
                wakeHousekeeper();
            }
            return List.of();
        }

        private final AtomicLong wakeEpoch = new AtomicLong();

        private void awaitWake(long timeoutMs) {
            long seen = wakeEpoch.get();
            long remainingNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
            wakeLock.lock();
            try {
                while (remainingNanos > 0 && wakeEpoch.get() == seen && !stopping.get() && !fenced.get()) {
                    remainingNanos = wakeCond.awaitNanos(remainingNanos);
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

    private static String formatError(Throwable t) {
        String msg = t.getMessage();
        String base = t.getClass().getName() + (msg != null ? ": " + msg : "");
        return base.length() > 2000 ? base.substring(0, 2000) : base;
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

    // -----------------------------------------------------------------------
    // Active task handle
    // -----------------------------------------------------------------------
    private final class ActiveTaskHandle<T> implements Task<T> {
        private final PostgresProtocol.ClaimedRow row;
        private final String topicName;
        private final @Nullable T payload;
        private final AtomicBoolean cancelRequested = new AtomicBoolean();
        private final List<CommitHook> hooks = new CopyOnWriteArrayList<>();

        ActiveTaskHandle(PostgresProtocol.ClaimedRow row, String topicName, @Nullable T payload) {
            this.row = row;
            this.topicName = topicName;
            this.payload = payload;
        }

        void markCancelRequested() {
            cancelRequested.set(true);
        }

        List<CommitHook> commitHooks() {
            return hooks;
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
        public int claimToken() {
            return row.claimToken();
        }

        @Override
        public int failures() {
            return row.failures();
        }

        @Override
        public @Nullable String groupKey() {
            return row.groupKey();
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
            pendingProgress.put(row.taskId(), new PostgresProtocol.ProgressUpdate(row.taskId(), row.claimToken(), percent, message));
        }

        @Override
        public void onCommit(CommitHook hook) {
            hooks.add(Objects.requireNonNull(hook, "hook"));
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
        public int reviveDeadLetters(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            int revived = inTransaction(dataSource, conn -> protocol.reviveDeadLetters(conn, taskIds));
            if (revived > 0) {
                wakeAllTopics();
            }
            return revived;
        }

        @Override
        public int cancel(long... taskIds) {
            if (taskIds.length == 0) {
                return 0;
            }
            return inTransaction(dataSource, conn -> protocol.cancelTasks(conn, taskIds));
        }

        @Override
        public Optional<Long> replay(long taskId, Instant completedAt) {
            Optional<Long> replayed = inTransaction(dataSource, conn -> protocol.replayOutcome(conn, taskId, completedAt));
            if (replayed.isPresent()) {
                wakeAllTopics();
            }
            return replayed;
        }

        @Override
        public List<CompletedTask> recentOutcomes(TopicRef<?> topic, int limit) {
            return inTransaction(dataSource, conn -> {
                Short tid = protocol.findTopicId(conn, topic.name());
                if (tid == null) {
                    return List.of();
                }
                return protocol.recentOutcomes(conn, tid, topic.name(), limit);
            });
        }
    }
}
