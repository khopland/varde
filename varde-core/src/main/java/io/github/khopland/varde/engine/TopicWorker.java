package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimGate;

import org.jspecify.annotations.Nullable;

// -----------------------------------------------------------------------
// Virtual-thread topic worker (zero DB connection held during handler!)
// -----------------------------------------------------------------------
final class TopicWorker<T> {

    private final VardeEngine engine;
    final DecisionCommitter<T> committer;
    final int topicId;
    final String topicName;
    final TopicOptions options;
    final boolean synchronousCommit;
    final @Nullable TaskHandler<T> singleHandler;
    final @Nullable BatchHandler<T> batchHandler;
    final PayloadCodec<T> codec;
    final List<ClaimGate> claimGates;
    final BatchContextRegistration<?>[] batchContexts;
    final @Nullable TopicHealthWindow healthWindow;
    final AtomicReferenceArray<@Nullable Instant> slotDeferredUntil;
    final java.util.concurrent.ThreadFactory handlerThreads;
    final AtomicInteger shardCursor = new AtomicInteger();
    final AtomicInteger inFlight = new AtomicInteger();
    // Slots between the topic-hold check and the inFlight increment (claiming, gating, releasing prefetch).
    // Incremented BEFORE the hold check so a test hold installer that sees zero here and in inFlight
    // knows every slot will observe the hold before its next claim.
    final AtomicInteger claimWindow = new AtomicInteger();
    final AtomicLong totalClaims = new AtomicLong();
    /** Tasks claimed together with the previous batch's completion (E1 or appended to the completion transaction). */
    final AtomicLong prefetchedClaims = new AtomicLong();
    final ReentrantLock wakeLock = new ReentrantLock();
    final Condition wakeCond = wakeLock.newCondition();
    final Condition gateWakeCond = wakeLock.newCondition();
    final AtomicLong wakeEpoch = new AtomicLong();
    final AtomicLong gateWakeEpoch = new AtomicLong();
    // Guarded by wakeLock for mutations; AtomicInteger lets the busy hot path check for zero idle slots lock-free.
    final AtomicInteger idleWaiters = new AtomicInteger();
    boolean idlePollerAssigned;
    int wakePermits;
    final AtomicBoolean workerDraining = new AtomicBoolean();
    final AtomicBoolean workerForceStop = new AtomicBoolean();
    final AtomicBoolean workerPaused = new AtomicBoolean();
    final List<Future<?>> slotFutures = new CopyOnWriteArrayList<>();
    volatile CountDownLatch slotsExited = new CountDownLatch(0);

    TopicWorker(
        VardeEngine engine,
        int topicId,
        String topicName,
        TopicOptions options,
        @Nullable TaskHandler<T> singleHandler,
        @Nullable BatchHandler<T> batchHandler,
        PayloadCodec<T> codec,
        List<ClaimGate> claimGates,
        BatchContextRegistration<?>[] batchContexts
    ) {
        this.engine = engine;
        this.committer = new DecisionCommitter<>(this, engine);
        this.topicId = topicId;
        this.topicName = topicName;
        this.options = options;
        this.synchronousCommit = options.synchronousCommit() != null
            ? options.synchronousCommit()
            : engine.defaultSynchronousCommit;
        this.singleHandler = singleHandler;
        this.batchHandler = batchHandler;
        this.codec = codec;
        this.claimGates = claimGates;
        this.batchContexts = batchContexts;
        this.healthWindow = options.healthPolicy() != null && options.healthPolicy().maxFailureRate() != null
            ? new TopicHealthWindow(options.healthPolicy().failureWindow())
            : null;
        int slotCount = batchHandler != null
            ? options.concurrency()
            : (options.concurrency() + options.batchSize() - 1) / options.batchSize();
        this.slotDeferredUntil = new AtomicReferenceArray<>(slotCount);
        this.handlerThreads = Thread.ofVirtual().name("varde-" + topicName + "-task-", 0).factory();
    }

    void start() {
        ExecutorService exec = Objects.requireNonNull(engine.workerExecutor);
        int slotCount = slotDeferredUntil.length();
        CountDownLatch latch = new CountDownLatch(slotCount);
        this.slotsExited = latch;
        int submitted = 0;
        try {
            if (batchHandler != null) {
                // Batch handlers: concurrency = batch invocations at once, each with up to batchSize tasks
                for (int i = 0; i < options.concurrency(); i++) {
                    final int slot = i;
                    slotFutures.add(exec.submit(() -> workerLoop(slot, options.batchSize())));
                    submitted++;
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
                slotFutures.add(exec.submit(() -> workerLoop(slot, claimLimit)));
                submitted++;
                remaining -= claimLimit;
            }
        } catch (Throwable t) {
            for (int i = submitted; i < slotCount; i++) {
                latch.countDown();
            }
            throw t;
        }
    }

    boolean isStopping() {
        return workerDraining.get() || engine.draining.get() || engine.closed.get() || engine.healthReporter.isFenced();
    }

    boolean isPaused() {
        return workerPaused.get();
    }

    /** Stops this worker from claiming new tasks while keeping its slots alive until {@link #resume()}. */
    void pause() {
        workerPaused.set(true);
        wakeAll();
    }

    /** Resumes claiming on a locally paused worker. */
    void resume() {
        if (workerPaused.compareAndSet(true, false)) {
            wakeAll();
        }
    }

    /**
     * Gracefully drains and stops only this topic's worker slots without affecting other topics.
     *
     * @return {@code true} if all slots exited cleanly within {@code timeout}, {@code false} if forced
     */
    boolean drainAndStop(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        workerDraining.set(true);
        wakeForGate();
        CountDownLatch latch = this.slotsExited;
        boolean drained = false;
        try {
            drained = latch.await(Math.max(0L, timeout.toMillis()), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!drained) {
            workerForceStop.set(true);
            for (Future<?> f : slotFutures) {
                f.cancel(true);
            }
        }
        return drained;
    }

    String topicName() {
        return topicName;
    }

    int inFlightCount() {
        return inFlight.get();
    }

    /** Executing/committing batches plus slots that passed (or are about to pass) the topic-hold check. */
    int busyCount() {
        return inFlight.get() + claimWindow.get();
    }

    boolean leaveClaimWindow() {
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

    void wakeOneIdleIfAvailable() {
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
        Instant now = engine.engineNow();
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
    void trackClaimed(List<PostgresProtocol.ClaimedRow> rows) {
        boolean checkOrphans = !engine.orphanCandidates.isEmpty();
        for (PostgresProtocol.ClaimedRow row : rows) {
            engine.claimedInFlight.add(row.taskId());
            if (checkOrphans) {
                engine.orphanCandidates.remove(row.taskId());
            }
        }
    }

    void untrackClaimed(List<PostgresProtocol.ClaimedRow> rows) {
        for (PostgresProtocol.ClaimedRow row : rows) {
            engine.claimedInFlight.remove(row.taskId());
        }
    }

    void releasePrefetchedOnDrain(List<PostgresProtocol.ClaimedRow> prefetched) {
        if (prefetched.isEmpty()) {
            return;
        }
        try {
            if (!engine.healthReporter.isFenced() && !engine.closed.get()) {
                int n = prefetched.size();
                Decision[] decisions = new Decision[n];
                Arrays.fill(decisions, Decision.retryUncounted(Duration.ZERO, new VardeException("Worker draining before execution")));
                @SuppressWarnings("unchecked")
                ActiveTaskHandle<T>[] emptyHandles = (ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[n];
                // claimLimit 0: never complete-and-claim while releasing
                committer.commitDecisionsWithFallback(prefetched, emptyHandles, decisions, 0, Map.of(), null, null);
            }
        } catch (RuntimeException e) {
            VardeEngine.log.debug("Failed to release {} prefetched row(s) on drain for topic {}: {}",
                prefetched.size(), topicName, e.getMessage());
        } finally {
            untrackClaimed(prefetched);
            if (!claimGates.isEmpty()) {
                // The gates granted permits for these rows when they were claimed, and no batch will run them
                notifyGatesBatchFinished(prefetched.size());
            }
        }
    }

    void workerLoop(int slot, int claimLimit) {
        Thread.currentThread().setName("varde-" + topicName + "-" + slot);
        List<PostgresProtocol.ClaimedRow> prefetched = List.of();
        // A BatchContext spans its whole claimed batch, so topics that use one are never split
        SlotTasks<T> slotTasks = singleHandler != null && batchContexts.length == 0 && claimLimit > 1
            ? new SlotTasks<>(this, engine, singleHandler, claimLimit)
            : null;
        try {
            while (!isStopping()) {
                boolean inClaimWindow = false;
                try {
                    if (slotTasks != null) {
                        slotTasks.throwIfFatal();
                    }
                    // Stragglers of earlier batches still occupy part of the slot
                    int room = slotTasks != null ? slotTasks.room() : claimLimit;
                    boolean claimedAllReady = false;
                    // Read the wake epochs BEFORE claiming: a push or gate wake arriving while
                    // claiming or evaluating gates must still cut the following wait short.
                    long wakeSeen = wakeEpoch.get();
                    long gateWakeSeen = gateWakeEpoch.get();
                    claimWindow.incrementAndGet();
                    inClaimWindow = true;
                    if (workerPaused.get() || engine.isHeldForClaim(topicName)) {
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
                        rows = claimBatch(room);
                        trackClaimed(rows);
                        claimedAllReady = rows.size() < room && engine.protocol.isFifoHint(topicId);
                    } else {
                        GateGrant grant = acquireGates(room);
                        Duration deferDelay = grant.deferDelay();
                        if (deferDelay != null) {
                            inClaimWindow = leaveClaimWindow();
                            if (deferDelay.isZero()) {
                                slotDeferredUntil.set(slot, null);
                                awaitGateWakeNanos(gateWakeSeen, TimeUnit.MILLISECONDS.toNanos(1L));
                            } else {
                                Duration clamped = EngineSupport.clampDelay(deferDelay);
                                slotDeferredUntil.set(slot, engine.engineNow().plus(clamped));
                                Duration sleepDur = clamped.compareTo(VardeEngine.MAX_GATE_SLEEP) > 0 ? VardeEngine.MAX_GATE_SLEEP : clamped;
                                awaitGateWakeNanos(gateWakeSeen, sleepDur.toNanos());
                            }
                            continue;
                        }

                        slotDeferredUntil.set(slot, null);
                        int claimed = 0;
                        try {
                            rows = claimBatch(grant.limit());
                            claimed = rows.size();
                            trackClaimed(rows);
                        } finally {
                            grant.release(claimed);
                        }
                    }

                    if (rows.isEmpty()) {
                        inClaimWindow = leaveClaimWindow();
                        awaitIdle(wakeSeen, idlePollMillis());
                        continue;
                    }

                    // A full batch hints that more work may be waiting; wake one idle sibling to cascade.
                    if (rows.size() >= room) {
                        wakeOneIdleIfAvailable();
                    }

                    totalClaims.addAndGet(rows.size());
                    inFlight.incrementAndGet();
                    inClaimWindow = leaveClaimWindow();
                    // Read before the batch commits: a push landing after E1's claim snapshot bumps the
                    // epoch past this value, so idling on a drained E1 below can never miss it.
                    long preCommitWake = wakeEpoch.get();
                    DecisionCommitter.NextBatch next;
                    try {
                        next = slotTasks != null ? slotTasks.execute(rows) : executeAndFinish(rows, claimLimit);
                    } finally {
                        inFlight.decrementAndGet();
                    }
                    prefetched = next.rows();
                    if (next.drained() && !isStopping()) {
                        // E1 already claimed and found the queue empty: idle instead of claiming again
                        awaitIdle(preCommitWake, idlePollMillis());
                    } else if (claimedAllReady && slotTasks != null && slotTasks.allStillRunning() && !isStopping()) {
                        // The claim took everything ready and nothing has been committed since
                        awaitIdle(wakeSeen, idlePollMillis());
                    }
                } catch (Throwable t) {
                    if (inClaimWindow) {
                        inClaimWindow = leaveClaimWindow();
                    }
                    if (EngineSupport.isFatalError(t)) {
                        throw (Error) t;
                    }
                    if (isStopping()) {
                        return;
                    }
                    VardeEngine.log.warn("Worker loop error on topic {}: {}", topicName, t.getMessage());
                    EngineSupport.sleepQuietly(Math.min(options.pollInterval().toMillis(), 500L));
                }
            }
        } finally {
            slotDeferredUntil.set(slot, null);
            if (!prefetched.isEmpty()) {
                releasePrefetchedOnDrain(prefetched);
            }
            if (slotTasks != null) {
                slotTasks.awaitStragglers();
            }
            slotsExited.countDown();
        }
    }

    /**
     * Claims up to {@code limit} tasks. Both FIFO and SINGULAR claims run as a single
     * auto-committed statement (no separate COMMIT round trip); only ordering-switch fallbacks
     * open an explicit transaction.
     */
    List<PostgresProtocol.ClaimedRow> claimBatch(int limit) {
        if (engine.protocol.isFifoHint(topicId)) {
            Optional<List<PostgresProtocol.ClaimedRow>> fifo = engine.tx.inAutoCommitRetrying(engine.dataSource, false, conn ->
                Optional.ofNullable(engine.protocol.claimFifoSingleStatement(conn, topicId, engine.nodeId.get(), limit, synchronousCommit)));
            if (fifo.isPresent()) {
                return fifo.get();
            }
        }
        int shard = shardCursor.getAndIncrement() & 63;
        Optional<List<PostgresProtocol.ClaimedRow>> singular = engine.tx.inAutoCommitRetrying(engine.dataSource, false, conn ->
            Optional.ofNullable(engine.protocol.claimSingularSingleStatement(conn, topicId, engine.nodeId.get(), limit, shard, synchronousCommit)));
        if (singular.isPresent()) {
            return singular.get();
        }
        return engine.tx.inTransactionRetrying(
            engine.dataSource,
            false,
            synchronousCommit,
            conn -> engine.protocol.claim(conn, topicId, engine.nodeId.get(), limit, shard)
        );
    }

    /**
     * Permits from this topic's {@link ClaimGate}s for one claim: either a narrowed {@code limit} that
     * the caller must {@link #release} with the number of rows it actually claimed, or a
     * {@code deferDelay} (every gate that allowed has already been unwound).
     */
    final class GateGrant {
        private final int[] granted;
        private final int acquired;
        private final int limit;
        private final @Nullable Duration deferDelay;
        private boolean released;

        GateGrant(int[] granted, int acquired, int limit, @Nullable Duration deferDelay) {
            this.granted = granted;
            this.acquired = acquired;
            this.limit = limit;
            this.deferDelay = deferDelay;
        }

        int limit() {
            return limit;
        }

        @Nullable Duration deferDelay() {
            return deferDelay;
        }

        /** Calls {@link ClaimGate#afterClaim} on every gate that allowed, once. */
        void release(int claimed) {
            if (!released) {
                released = true;
                unwindGates(granted, acquired, claimed);
            }
        }
    }

    /** Runs every gate's {@link ClaimGate#beforeClaim} in order for a claim of up to {@code limit} tasks. */
    GateGrant acquireGates(int limit) {
        int gateCount = claimGates.size();
        int[] granted = new int[gateCount];
        int acquiredCount = 0;
        int effectiveLimit = limit;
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
            return new GateGrant(granted, 0, 0, deferDelay);
        }
        return new GateGrant(granted, acquiredCount, effectiveLimit, null);
    }

    void unwindGates(int[] granted, int acquiredCount, int claimed) {
        for (int i = acquiredCount - 1; i >= 0; i--) {
            try {
                claimGates.get(i).afterClaim(granted[i], claimed);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                VardeEngine.log.warn("ClaimGate.afterClaim failed on topic {}: {}", topicName, t.getMessage());
            }
        }
    }

    void notifyGatesBatchFinished(int claimed) {
        for (int i = claimGates.size() - 1; i >= 0; i--) {
            try {
                claimGates.get(i).onBatchFinished(claimed);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                VardeEngine.log.warn("ClaimGate.onBatchFinished failed on topic {}: {}", topicName, t.getMessage());
            }
        }
    }

    /**
     * Lets go of the encoded payloads of a claimed batch once they are decoded: the rows themselves are kept
     * until their decisions are committed. {@code rows} is the list a claim returned, which is always mutable.
     */
    static void dropPayloads(List<PostgresProtocol.ClaimedRow> rows) {
        rows.replaceAll(PostgresProtocol.ClaimedRow::withoutPayload);
    }

    private void safeScopeError(VardeObserver.Scope scope, Throwable error) {
        try {
            scope.onError(error);
        } catch (RuntimeException e) {
            VardeEngine.log.warn("VardeObserver.Scope.onError failed on topic {}: {}", topicName, e.getMessage());
        }
    }

    DecisionCommitter.NextBatch executeAndFinish(List<PostgresProtocol.ClaimedRow> rows, int claimLimit) {
        Error fatal = null;
        @Nullable BatchContext[] activeContexts = null;
        ActiveTaskHandle<T> @Nullable [] handleArr = null;
        try {
            int n = rows.size();
            Map<Long, TaskEvent.Run> runs = emitClaimed(rows);
            BatchDeadline batchDeadline = new BatchDeadline(options.batchDeadline(), InstantSource.system());
            boolean interruptOnCancel = singleHandler != null || n == 1;
            @SuppressWarnings("unchecked")
            ActiveTaskHandle<T>[] createdHandles = (ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[n];
            handleArr = createdHandles;
            Decision[] decisions = new Decision[n];
            long[] durationNanos = engine.eventsEnabled ? new long[n] : null;
            int runnableCount = 0;
            int firstRunnableIdx = -1;

            for (int i = 0; i < n; i++) {
                PostgresProtocol.ClaimedRow row = rows.get(i);
                Throwable injected = engine.injectedFailure(topicName);
                if (injected != null) {
                    // VardeTester.failNext: fail this execution as if the handler had thrown, without running it
                    decisions[i] = Decision.retry(injected);
                    continue;
                }
                try {
                    T payload = row.payload() != null ? codec.decode(row.payload()) : null;
                    ActiveTaskHandle<T> handle = new ActiveTaskHandle<>(
                        engine, row, topicName, payload, batchDeadline, interruptOnCancel);
                    handleArr[i] = handle;
                    if (firstRunnableIdx < 0) {
                        firstRunnableIdx = i;
                    }
                    runnableCount++;
                    engine.activeTasks.put(row.taskId(), handle);
                } catch (Throwable t) {
                    if (EngineSupport.isFatalError(t)) {
                        throw (Error) t;
                    }
                    decisions[i] = Decision.deadLetter(t);
                }
            }
            dropPayloads(rows);

            if (runnableCount > 0) {
                DeadlineGuard deadlineGuard = armDeadline(batchDeadline, handleArr);
                List<Task<T>> contextTasks = null;
                boolean contextInitFailed = false;
                try {
                    if (batchContexts.length > 0) {
                        List<Task<T>> tasks = new ArrayList<>(runnableCount);
                        for (int i = 0; i < n; i++) {
                            ActiveTaskHandle<T> h = handleArr[i];
                            if (h != null) {
                                tasks.add(h);
                            }
                        }
                        contextTasks = Collections.unmodifiableList(tasks);
                        activeContexts = new BatchContext[batchContexts.length];
                        Map<Class<?>, Object> bound = HashMap.newHashMap(batchContexts.length * 2);
                        Thread current = Thread.currentThread();
                        for (int i = 0; i < n; i++) {
                            ActiveTaskHandle<T> h = handleArr[i];
                            if (h != null) {
                                h.attachThreadForDeadline(current);
                            }
                        }
                        try {
                            for (int c = 0; c < batchContexts.length; c++) {
                                BatchContextRegistration<?> reg = batchContexts[c];
                                BatchContext ctx = reg.create(topicName, contextTasks);
                                activeContexts[c] = ctx;
                                for (Class<?> type : reg.types()) {
                                    bound.put(type, ctx);
                                }
                            }
                            Map<Class<?>, Object> immutableBound = Map.copyOf(bound);
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> h = handleArr[i];
                                if (h != null) {
                                    h.bindBatchContexts(immutableBound);
                                }
                            }
                        } catch (Throwable t) {
                            contextInitFailed = true;
                            Decision d = batchDeadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted())
                                ? classifyFailure(new VardeException(batchDeadline.exceededMessage(), t))
                                : classifyFailure(t);
                            for (int i = 0; i < n; i++) {
                                if (handleArr[i] != null) {
                                    decisions[i] = d;
                                }
                            }
                            if (EngineSupport.isFatalError(t)) {
                                fatal = (Error) t;
                            }
                        } finally {
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> h = handleArr[i];
                                if (h != null) {
                                    h.detachThread();
                                }
                            }
                        }
                    }

                    if (!contextInitFailed && singleHandler != null) {
                        if (runnableCount == 1) {
                            fatal = runOne(singleHandler, handleArr[firstRunnableIdx], firstRunnableIdx, batchDeadline, decisions, durationNanos);
                        } else {
                            // Run the claimed batch in parallel on virtual threads without per-batch ExecutorService
                            // or ConcurrentHashMap allocations: slot firstRunnableIdx runs on this virtual thread and
                            // the remaining (runnableCount - 1) run on freshly spawned virtual threads writing directly
                            // into their own array slots before counting down the latch.
                            CountDownLatch latch = new CountDownLatch(runnableCount - 1);
                            Thread[] spawned = new Thread[runnableCount - 1];
                            AtomicReference<@Nullable Error> parallelFatal = new AtomicReference<>();
                            TaskHandler<T> handler = singleHandler;
                            int sIdx = 0;
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> handle = handleArr[i];
                                if (handle == null || i == firstRunnableIdx) {
                                    continue;
                                }
                                final int slotIdx = i;
                                final ActiveTaskHandle<T> h = handle;
                                Thread vt = handlerThreads.newThread(() -> {
                                    try {
                                        Error e = runOne(handler, h, slotIdx, batchDeadline, decisions, durationNanos);
                                        if (e != null) {
                                            parallelFatal.compareAndSet(null, e);
                                        }
                                    } finally {
                                        latch.countDown();
                                    }
                                });
                                spawned[sIdx++] = vt;
                                vt.start();
                            }
                            Error localFatal = runOne(handler, handleArr[firstRunnableIdx], firstRunnableIdx, batchDeadline, decisions, durationNanos);
                            if (localFatal != null) {
                                parallelFatal.compareAndSet(null, localFatal);
                            }
                            boolean interrupted = false;
                            while (true) {
                                try {
                                    latch.await();
                                    break;
                                } catch (InterruptedException ie) {
                                    interrupted = true;
                                    for (Thread vt : spawned) {
                                        if (vt != null) {
                                            vt.interrupt();
                                        }
                                    }
                                }
                            }
                            if (interrupted) {
                                Thread.currentThread().interrupt();
                            }
                            fatal = parallelFatal.get();
                        }
                    } else if (!contextInitFailed && batchHandler != null) {
                        List<ActiveTaskHandle<T>> handles = new ArrayList<>(runnableCount);
                        List<Task<T>> publicTasks = contextTasks;
                        List<Task<T>> builtTasks = publicTasks == null ? new ArrayList<>(runnableCount) : null;
                        for (int i = 0; i < n; i++) {
                            ActiveTaskHandle<T> h = handleArr[i];
                            if (h != null) {
                                handles.add(h);
                                if (builtTasks != null) {
                                    builtTasks.add(h);
                                }
                            }
                        }
                        if (publicTasks == null) {
                            publicTasks = Collections.unmodifiableList(builtTasks);
                        }
                        long t0 = durationNanos != null ? System.nanoTime() : 0L;
                        Thread current = Thread.currentThread();
                        for (ActiveTaskHandle<T> h : handles) {
                            h.attachThread(current);
                        }
                        VardeObserver.Scope scope = engine.safeOpenBatchScope(topicName, handles);
                        try (scope) {
                            Map<Long, Decision> returned;
                            List<Task<T>> batchTasks = publicTasks;
                            try {
                                returned = TopicScope.callWithOwner(engine, () -> batchHandler.handle(batchTasks));
                            } catch (Throwable t) {
                                safeScopeError(scope, t);
                                throw t;
                            }
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> h = handleArr[i];
                                if (h == null) {
                                    continue;
                                }
                                Decision d = returned.get(h.id());
                                if (d instanceof Decision.Retry r && r.cause() instanceof InterruptedException) {
                                    if (h.isCancelRequested()) {
                                        d = Decision.cancelled();
                                    } else if (batchDeadline.isPassed()) {
                                        d = classifyFailure(new VardeException(batchDeadline.exceededMessage(), r.cause()));
                                    }
                                }
                                decisions[i] = d != null ? d : Decision.success();
                            }
                        } catch (Throwable t) {
                            boolean deadlineHit = batchDeadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted());
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> h = handleArr[i];
                                if (h == null || decisions[i] != null) {
                                    continue;
                                }
                                Decision d;
                                if (h.isCancelRequested() && (t instanceof InterruptedException || current.isInterrupted())) {
                                    d = Decision.cancelled();
                                } else if (deadlineHit) {
                                    d = classifyFailure(new VardeException(batchDeadline.exceededMessage(), t));
                                } else {
                                    d = classifyFailure(t);
                                }
                                decisions[i] = d;
                            }
                            if (EngineSupport.isFatalError(t)) {
                                fatal = (Error) t;
                            }
                        } finally {
                            for (ActiveTaskHandle<T> h : handles) {
                                h.detachThread();
                            }
                            if (durationNanos != null) {
                                long batchDur = System.nanoTime() - t0;
                                for (int i = 0; i < n; i++) {
                                    if (handleArr[i] != null) {
                                        durationNanos[i] = batchDur;
                                    }
                                }
                            }
                        }
                    }

                    if (activeContexts != null && contextTasks != null && !contextInitFailed && fatal == null) {
                        if (!batchDeadline.isPassed() && !isStopping()) {
                            // Clear any per-task cancel interrupt from slot firstRunnableIdx before batch post-processing
                            Thread.interrupted();
                        }
                        Map<Long, Decision> decisionMap = LinkedHashMap.newLinkedHashMap(runnableCount);
                        Map<Long, Integer> slotById = HashMap.newHashMap(runnableCount);
                        for (int i = 0; i < n; i++) {
                            ActiveTaskHandle<T> h = handleArr[i];
                            if (h != null) {
                                Decision classified = decisions[i] != null ? classifyDecision(decisions[i]) : Decision.success();
                                decisions[i] = classified;
                                decisionMap.put(h.id(), classified);
                                slotById.put(h.id(), i);
                            }
                        }
                        Thread current = Thread.currentThread();
                        for (int i = 0; i < n; i++) {
                            ActiveTaskHandle<T> h = handleArr[i];
                            if (h != null) {
                                h.attachThreadForDeadline(current);
                            }
                        }
                        try {
                            Map<Long, Decision> unmodifiableDecisions = Collections.unmodifiableMap(decisionMap);
                            for (BatchContext ctx : activeContexts) {
                                if (ctx == null) {
                                    continue;
                                }
                                Map<Long, Decision> overrides = ctx.apply(contextTasks, unmodifiableDecisions);
                                if (overrides != null && !overrides.isEmpty()) {
                                    for (Map.Entry<Long, Decision> entry : overrides.entrySet()) {
                                        Integer idx = slotById.get(entry.getKey());
                                        if (idx == null) {
                                            throw new IllegalStateException(
                                                "BatchContext.apply returned decision for unknown task id " + entry.getKey());
                                        }
                                        Decision override = Objects.requireNonNull(
                                            entry.getValue(), "BatchContext.apply returned null Decision");
                                        Decision merged = Decision.merge(decisions[idx], classifyDecision(override));
                                        decisions[idx] = merged;
                                        decisionMap.put(entry.getKey(), merged);
                                    }
                                }
                            }
                        } catch (Throwable t) {
                            Decision d = batchDeadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted())
                                ? classifyFailure(new VardeException(batchDeadline.exceededMessage(), t))
                                : classifyFailure(t);
                            for (int i = 0; i < n; i++) {
                                if (handleArr[i] != null) {
                                    decisions[i] = decisions[i] != null ? Decision.merge(decisions[i], d) : d;
                                }
                            }
                            if (EngineSupport.isFatalError(t)) {
                                fatal = (Error) t;
                            }
                        } finally {
                            for (int i = 0; i < n; i++) {
                                ActiveTaskHandle<T> h = handleArr[i];
                                if (h != null) {
                                    h.detachThread();
                                }
                            }
                        }
                    }
                } finally {
                    deadlineGuard.close();
                    for (int i = 0; i < n; i++) {
                        ActiveTaskHandle<T> h = handleArr[i];
                        if (h != null) {
                            engine.activeTasks.remove(h.id());
                        }
                    }
                    if (!engine.forceShutdown.get() && !workerForceStop.get() && !engine.closed.get()) {
                        // Clear any deadline/cancel interrupt before committing decisions to Postgres
                        Thread.interrupted();
                    }
                }
            }
            if (!claimGates.isEmpty()) {
                notifyGatesBatchFinished(n);
            }

            // H-A: Any task without an explicit decision (e.g., skipped after a fatal sibling error) MUST retry, never succeed!
            if (fatal != null) {
                Decision abortRetry = Decision.retryUncounted(Duration.ZERO, new VardeException("Aborted due to fatal error on sibling task"));
                for (int i = 0; i < n; i++) {
                    if (decisions[i] == null) {
                        decisions[i] = abortRetry;
                    }
                }
            }

            // If fenced while executing, drop immediately — do NOT hammer an unreachable DB
            if (engine.healthReporter.isFenced() || engine.closed.get()) {
                if (fatal != null) {
                    throw fatal;
                }
                return DecisionCommitter.NextBatch.NONE;
            }

            // Apply RetryPolicy exception classification to default counted retries
            for (int i = 0; i < n; i++) {
                Decision raw = decisions[i];
                if (raw != null) {
                    decisions[i] = classifyDecision(raw);
                }
            }

            DecisionCommitter.NextBatch next = committer.commitDecisionsWithFallback(
                rows, handleArr, decisions, claimLimit, runs, durationNanos, activeContexts);
            if (fatal != null) {
                if (!next.rows().isEmpty()) {
                    releasePrefetchedOnDrain(next.rows());
                }
                throw fatal;
            }
            return next;
        } finally {
            if (handleArr != null) {
                VardeException uncommitted = null;
                for (ActiveTaskHandle<T> h : handleArr) {
                    if (h != null && !h.stagedPushes().isEmpty()) {
                        if (uncommitted == null) {
                            uncommitted = new VardeException("Staged push was not committed");
                        }
                        h.closeStagedPushes(uncommitted);
                    }
                }
            }
            try {
                closeContexts(activeContexts, fatal);
            } finally {
                // M-10: Keep claimed rows tracked until AFTER DB commit returns so orphan reconciliation never races slow commits
                untrackClaimed(rows);
            }
        }
    }

    private void closeContexts(@Nullable BatchContext @Nullable [] activeContexts, @Nullable Error priorFatal) {
        if (activeContexts == null) {
            return;
        }
        Error closeFatal = null;
        for (int c = activeContexts.length - 1; c >= 0; c--) {
            BatchContext ctx = activeContexts[c];
            if (ctx == null) {
                continue;
            }
            try {
                ctx.close();
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    if (closeFatal == null) {
                        closeFatal = (Error) t;
                    } else {
                        closeFatal.addSuppressed(t);
                    }
                } else {
                    VardeEngine.log.warn("BatchContext '{}' close() failed on topic {}: {}",
                        batchContexts[c].name(), topicName, t.getMessage());
                }
            }
        }
        if (closeFatal != null) {
            if (priorFatal != null) {
                priorFatal.addSuppressed(closeFatal);
            } else {
                throw closeFatal;
            }
        }
    }

    Decision classifyFailure(Throwable cause) {
        return switch (options.retryPolicy().classify(cause)) {
            case DEAD_LETTER -> Decision.deadLetter(cause);
            case NOT_COUNTED -> Decision.retryUncounted(cause);
            case COUNTED -> Decision.retry(cause);
        };
    }

    Decision classifyDecision(Decision decision) {
        if (decision instanceof Decision.Retry r && r.counted() && r.retryAfter() == null) {
            return classifyFailure(r.cause());
        }
        return decision;
    }

    /**
     * Gives a short deadline its own timer. Longer ones are left to the engine's periodic
     * {@link Housekeeper#sweepDeadlines sweep} over the active tasks, so a batch that finishes long before its
     * deadline, as almost all do, never touches the timer queue every worker would share.
     */
    DeadlineGuard armDeadline(BatchDeadline deadline, @Nullable ActiveTaskHandle<T>[] handles) {
        if (deadline.remainingNanos() > DeadlineGuard.DIRECT_TIMER_MAX_NANOS) {
            return DeadlineGuard.NOOP;
        }
        ScheduledExecutorService sched = engine.deadlineScheduler;
        if (sched == null || sched.isShutdown()) {
            return DeadlineGuard.NOOP;
        }
        return new DeadlineGuard(sched, deadline, handles);
    }

    /**
     * Runs one task's handler on the current thread, recording its decision and duration in its slot.
     * H2 & M-11: catches Throwable (AssertionError, StackOverflowError, ...) so the worker survives;
     * returns the error only if it is fatal.
     */
    @Nullable Error runOne(
        TaskHandler<T> handler,
        ActiveTaskHandle<T> handle,
        int slotIdx,
        BatchDeadline batchDeadline,
        Decision[] decisions,
        long @Nullable [] durationNanos
    ) {
        long t0 = durationNanos != null ? System.nanoTime() : 0L;
        Thread current = Thread.currentThread();
        handle.attachThread(current);
        VardeObserver.Scope scope = handle.openScope();
        try (scope) {
            Decision d;
            try {
                d = TopicScope.call(engine, handle, () ->
                    Objects.requireNonNull(handler.handle(handle), "handler returned null Decision"));
            } catch (Throwable t) {
                safeScopeError(scope, t);
                throw t;
            }
            if (d instanceof Decision.Retry r && r.cause() != null) {
                safeScopeError(scope, r.cause());
            } else if (d instanceof Decision.DeadLetter dl && dl.cause() != null) {
                safeScopeError(scope, dl.cause());
            }
            decisions[slotIdx] = d;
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
            decisions[slotIdx] = decision;
            return EngineSupport.isFatalError(t) ? (Error) t : null;
        } finally {
            handle.detachThread();
            if (durationNanos != null) {
                durationNanos[slotIdx] = System.nanoTime() - t0;
            }
        }
    }

    /** Snapshots each claimed row for telemetry and reports one {@link TaskEvent.Claimed}; empty when nobody observes. */
    Map<Long, TaskEvent.Run> emitClaimed(List<PostgresProtocol.ClaimedRow> rows) {
        if (!engine.eventsEnabled) {
            return Map.of();
        }
        Instant claimedAt = Instant.now();
        Map<Long, TaskEvent.Run> runs = new LinkedHashMap<>(rows.size() * 2);
        for (PostgresProtocol.ClaimedRow row : rows) {
            runs.put(row.taskId(), new TaskEvent.Run(
                topicName, row.taskId(), row.identifier(), row.claimToken(), row.failures(),
                row.createdAt(), claimedAt, row.parentId(), row.rootId(), row.headers(), row.systemMeta()));
        }
        engine.emit(new TaskEvent.Claimed(topicName, List.copyOf(runs.values())));
        return runs;
    }

    /** Idle wait: longer while LISTEN is up, since other nodes' pushes and admin actions arrive as wake-ups. */
    long idlePollMillis() {
        WakeUpBus bus = engine.wakeUpBus;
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
    void awaitIdle(long seen, long timeoutMs) {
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
                while (!isStopping()) {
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
                        if (!idlePollerAssigned && wakePermits == 0 && !isStopping()) {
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
    void awaitWake(long seen, long timeoutMs) {
        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        wakeLock.lock();
        try {
            while (remainingNanos > 0 && wakeEpoch.get() == seen && !isStopping()) {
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
    void awaitGateWakeNanos(long seenGateEpoch, long timeoutNanos) {
        long remainingNanos = timeoutNanos;
        wakeLock.lock();
        try {
            while (remainingNanos > 0 && gateWakeEpoch.get() == seenGateEpoch && !isStopping()) {
                remainingNanos = gateWakeCond.awaitNanos(remainingNanos);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            wakeLock.unlock();
        }
    }
}
