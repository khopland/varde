package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.extension.ClaimGate;

import org.jspecify.annotations.Nullable;

// -----------------------------------------------------------------------
// Virtual-thread topic worker (zero DB connection held during handler!)
// -----------------------------------------------------------------------
final class TopicWorker<T> {

    private final VardeEngine engine;
    final DecisionCommitter<T> committer;
    final BatchExecutor<T> executor;
    final int topicId;
    final String topicName;
    final TopicOptions options;
    final boolean synchronousCommit;
    final @Nullable TaskHandler<T> singleHandler;
    final @Nullable BatchHandler<T> batchHandler;
    final PayloadCodec<T> codec;
    final ClaimGateCoordinator gates;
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
        this.executor = new BatchExecutor<>(this, engine);
        this.topicId = topicId;
        this.topicName = topicName;
        this.options = options;
        this.synchronousCommit = options.synchronousCommit() != null
            ? options.synchronousCommit()
            : engine.defaultSynchronousCommit;
        this.singleHandler = singleHandler;
        this.batchHandler = batchHandler;
        this.codec = codec;
        this.gates = new ClaimGateCoordinator(claimGates, topicName);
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
        if (gates.isEmpty() || inFlight.get() > 0) {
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
            if (!gates.isEmpty()) {
                // The gates granted permits for these rows when they were claimed, and no batch will run them
                gates.batchFinished(prefetched.size());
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
                    } else if (gates.isEmpty()) {
                        rows = claimBatch(room);
                        trackClaimed(rows);
                        claimedAllReady = rows.size() < room && engine.protocol.isFifoHint(topicId);
                    } else {
                        ClaimGateCoordinator.Grant grant = gates.acquire(room);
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
                        next = slotTasks != null ? slotTasks.execute(rows) : executor.executeAndFinish(rows, claimLimit);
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
     * Lets go of the encoded payloads of a claimed batch once they are decoded: the rows themselves are kept
     * until their decisions are committed. {@code rows} is the list a claim returned, which is always mutable.
     */
    static void dropPayloads(List<PostgresProtocol.ClaimedRow> rows) {
        rows.replaceAll(PostgresProtocol.ClaimedRow::withoutPayload);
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
