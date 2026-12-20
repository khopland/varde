package io.github.khopland.varde.engine;

import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;

/**
 * The tasks one worker slot of a {@link TaskHandler} topic has running, at most {@code capacity} at a time.
 *
 * <p>Tasks claimed together are committed together when they finish together, which keeps fast topics on one
 * round trip per batch. Once the slot has had room for another task for {@link #SPLIT_GRACE_NANOS} while some of the
 * batch is still running, the batch is split: the slot commits the finished tasks and goes on claiming, and
 * each straggler is committed when it finishes. A slow task therefore occupies only its own place. Stragglers
 * finishing while a straggler commit runs are committed together by the next one.
 *
 * <p>A straggler counts against {@code capacity} and {@link TopicWorker#inFlight} until it is committed, so
 * {@code concurrency}, topic holds and graceful shutdown include it.
 */
final class SlotTasks<T> {

    /** How long a batch with room to claim more waits for its running tasks before it is split. */
    static final long SPLIT_GRACE_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final TopicWorker<T> worker;
    private final VardeEngine engine;
    private final TaskHandler<T> handler;
    private final int capacity;

    private final ReentrantLock lock = new ReentrantLock();
    /** Signalled when a task finishes or a straggler is committed. */
    private final Condition changed = lock.newCondition();
    // Guarded by lock
    private final Set<Batch<T>> running = new HashSet<>();
    private final ArrayDeque<Item<T>> finishedStragglers = new ArrayDeque<>();
    private int stragglers;
    private boolean committingStragglers;
    private @Nullable Error stragglerFatal;

    // Slot thread only
    private boolean allStillRunning;

    /** One claimed batch. {@code done}, {@code doneCount}, {@code split} and {@code fatal} are guarded by {@link #lock}. */
    private static final class Batch<T> {
        final List<PostgresProtocol.ClaimedRow> rows;
        final Map<Long, TaskEvent.Run> runs;
        final @Nullable ActiveTaskHandle<T>[] handles;
        final Decision[] decisions;
        final long @Nullable [] durationNanos;
        final @Nullable Thread[] threads;
        final boolean[] done;
        int doneCount;
        boolean split;
        @Nullable Error fatal;
        DeadlineGuard deadlineGuard = DeadlineGuard.NOOP;

        @SuppressWarnings("unchecked")
        Batch(List<PostgresProtocol.ClaimedRow> rows, Map<Long, TaskEvent.Run> runs, boolean timed) {
            int n = rows.size();
            this.rows = rows;
            this.runs = runs;
            this.handles = (@Nullable ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[n];
            this.decisions = new Decision[n];
            this.durationNanos = timed ? new long[n] : null;
            this.threads = new Thread[n];
            this.done = new boolean[n];
        }
    }

    private record Item<T>(Batch<T> batch, int index) {
        PostgresProtocol.ClaimedRow row() {
            return batch.rows.get(index);
        }
    }

    SlotTasks(TopicWorker<T> worker, VardeEngine engine, TaskHandler<T> handler, int capacity) {
        this.worker = worker;
        this.engine = engine;
        this.handler = handler;
        this.capacity = capacity;
    }

    /** How many tasks the slot may claim now. Always positive between {@link #execute} calls. */
    int room() {
        lock.lock();
        try {
            return capacity - stragglers;
        } finally {
            lock.unlock();
        }
    }

    /** Rethrows a fatal error of a straggler on the slot thread, which then stops like for any other task. */
    void throwIfFatal() {
        Error fatal;
        lock.lock();
        try {
            fatal = stragglerFatal;
        } finally {
            lock.unlock();
        }
        if (fatal != null) {
            throw fatal;
        }
    }

    /** True when the last {@link #execute} returned before any of its tasks finished, so it committed nothing. */
    boolean allStillRunning() {
        return allStillRunning;
    }

    /**
     * Runs a claimed batch, each task on its own virtual thread, until it finished or was split. Commits the
     * finished tasks and claims the next batch with them when possible.
     */
    DecisionCommitter.NextBatch execute(List<PostgresProtocol.ClaimedRow> rows) {
        Batch<T> batch = start(rows);
        List<Item<T>> finished = awaitFinishedOrSplit(batch);
        allStillRunning = finished.isEmpty();
        if (finished.isEmpty()) {
            return DecisionCommitter.NextBatch.NONE;
        }
        Error fatal = batch.fatal;
        DecisionCommitter.NextBatch next = settle(finished, fatal == null ? room() : 0);
        if (fatal != null) {
            throw fatal;
        }
        return next;
    }

    private Batch<T> start(List<PostgresProtocol.ClaimedRow> rows) {
        BatchDeadline deadline = new BatchDeadline(worker.options.batchDeadline(), InstantSource.system());
        Batch<T> batch;
        try {
            batch = prepare(rows, deadline);
        } catch (Throwable t) {
            if (!worker.gates.isEmpty()) {
                worker.gates.batchFinished(rows.size());
            }
            // Nothing runs yet: stop tracking the rows, so orphan reconciliation returns them to the queue
            for (PostgresProtocol.ClaimedRow row : rows) {
                engine.activeTasks.remove(row.taskId());
            }
            worker.untrackClaimed(rows);
            throw t;
        }
        lock.lock();
        try {
            running.add(batch);
        } finally {
            lock.unlock();
        }
        for (int i = 0; i < rows.size(); i++) {
            Thread thread = batch.threads[i];
            if (thread == null) {
                finish(batch, i, null);
                continue;
            }
            try {
                thread.start();
            } catch (Throwable t) {
                batch.decisions[i] = Decision.retryUncounted(t);
                finish(batch, i, EngineSupport.isFatalError(t) ? (Error) t : null);
            }
        }
        return batch;
    }

    /** Decodes the claimed rows and creates a thread for each one that has something to run. */
    private Batch<T> prepare(List<PostgresProtocol.ClaimedRow> rows, BatchDeadline deadline) {
        int n = rows.size();
        Batch<T> batch = new Batch<>(rows, worker.emitClaimed(rows), engine.eventsEnabled);
        for (int i = 0; i < n; i++) {
            PostgresProtocol.ClaimedRow row = rows.get(i);
            Throwable injected = engine.injectedFailure(worker.topicName);
            if (injected != null) {
                // VardeTester.failNext: fail this execution as if the handler had thrown, without running it
                batch.decisions[i] = Decision.retry(injected);
                continue;
            }
            try {
                T payload = row.payload() != null ? worker.codec.decode(row.payload(), row.contentType()) : null;
                ActiveTaskHandle<T> handle = new ActiveTaskHandle<>(engine, row, worker.topicName, payload, deadline, true);
                final int index = i;
                batch.threads[i] = worker.handlerThreads.newThread(() -> run(batch, index, handle, deadline));
                batch.handles[i] = handle;
                engine.activeTasks.put(row.taskId(), handle);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    throw (Error) t;
                }
                batch.decisions[i] = Decision.deadLetter(t);
            }
        }
        TopicWorker.dropPayloads(rows);
        batch.deadlineGuard = worker.executor.armDeadline(deadline, batch.handles);
        return batch;
    }

    private void run(Batch<T> batch, int index, ActiveTaskHandle<T> handle, BatchDeadline deadline) {
        Error fatal;
        try {
            fatal = worker.executor.runOne(handler, handle, index, deadline, batch.decisions, batch.durationNanos);
        } catch (Throwable t) {
            // Thrown around the handler, not by it. The slot waits for every task, so it must still finish.
            batch.decisions[index] = Decision.retryUncounted(t);
            fatal = EngineSupport.isFatalError(t) ? (Error) t : null;
        }
        if (finish(batch, index, fatal)) {
            commitStragglers();
        }
    }

    /** Records that a task finished; returns true when the caller must commit the finished stragglers. */
    private boolean finish(Batch<T> batch, int index, @Nullable Error fatal) {
        engine.activeTasks.remove(batch.rows.get(index).taskId());
        boolean last;
        boolean commit = false;
        lock.lock();
        try {
            batch.done[index] = true;
            last = ++batch.doneCount == batch.done.length;
            if (last) {
                running.remove(batch);
            }
            if (fatal != null && batch.fatal == null) {
                batch.fatal = fatal;
            }
            if (batch.split) {
                if (fatal != null && stragglerFatal == null) {
                    stragglerFatal = fatal;
                }
                finishedStragglers.add(new Item<>(batch, index));
                if (!committingStragglers) {
                    committingStragglers = true;
                    commit = true;
                }
            }
            changed.signalAll();
        } finally {
            lock.unlock();
        }
        if (last) {
            batch.deadlineGuard.close();
        }
        return commit;
    }

    /** Waits for the batch, or splits it when the slot could claim more; returns the tasks that finished. */
    private List<Item<T>> awaitFinishedOrSplit(Batch<T> batch) {
        int n = batch.rows.size();
        boolean interrupted = false;
        List<Item<T>> finished = new ArrayList<>(n);
        lock.lock();
        try {
            long splitAt = 0L;
            boolean waitingToSplit = false;
            while (batch.doneCount < n) {
                boolean canSplit = !interrupted && batch.fatal == null
                    && capacity - stragglers - (n - batch.doneCount) > 0;
                try {
                    if (!canSplit) {
                        changed.await();
                        continue;
                    }
                    if (!waitingToSplit) {
                        waitingToSplit = true;
                        splitAt = System.nanoTime() + SPLIT_GRACE_NANOS;
                    }
                    long remaining = splitAt - System.nanoTime();
                    if (remaining <= 0L) {
                        break;
                    }
                    changed.awaitNanos(remaining);
                } catch (InterruptedException e) {
                    // Forced shutdown: stop the handlers and commit what they decide
                    interrupted = true;
                    interruptRunning();
                }
            }
            for (int i = 0; i < n; i++) {
                if (batch.done[i]) {
                    finished.add(new Item<>(batch, i));
                }
            }
            int still = n - finished.size();
            if (still > 0) {
                batch.split = true;
                stragglers += still;
                worker.inFlight.addAndGet(still);
            }
        } finally {
            lock.unlock();
        }
        if (interrupted && isForced()) {
            Thread.currentThread().interrupt();
        }
        return finished;
    }

    /** Waits until every straggler is committed; an interrupt (forced shutdown) is passed on to their handlers. */
    void awaitStragglers() {
        boolean interrupted = false;
        lock.lock();
        try {
            while (stragglers > 0) {
                try {
                    changed.await();
                } catch (InterruptedException e) {
                    interrupted = true;
                    interruptRunning();
                }
            }
        } finally {
            lock.unlock();
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Interrupts every handler that has not returned yet. Call with {@link #lock} held. */
    private void interruptRunning() {
        for (Batch<T> batch : running) {
            for (int i = 0; i < batch.threads.length; i++) {
                Thread thread = batch.threads[i];
                if (thread != null && !batch.done[i]) {
                    thread.interrupt();
                }
            }
        }
    }

    private boolean isForced() {
        return engine.forceShutdown.get() || worker.workerForceStop.get() || engine.closed.get();
    }

    private void commitStragglers() {
        if (!engine.closed.get()) {
            // Clear a deadline, cancel, or forced-stop interrupt so finished handlers can commit during FORCED_STOP_GRACE
            Thread.interrupted();
        }
        while (true) {
            List<Item<T>> items;
            lock.lock();
            try {
                if (finishedStragglers.isEmpty()) {
                    committingStragglers = false;
                    return;
                }
                items = new ArrayList<>(finishedStragglers);
                finishedStragglers.clear();
            } finally {
                lock.unlock();
            }
            // Before settling, which lets go of the decisions
            boolean mayHaveReadied = mayHaveReadied(items);
            try {
                settle(items, 0);
            } catch (Throwable t) {
                if (EngineSupport.isFatalError(t)) {
                    lock.lock();
                    try {
                        stragglerFatal = (Error) t;
                    } finally {
                        lock.unlock();
                    }
                } else if (!worker.isStopping()) {
                    VardeEngine.log.warn("Failed to commit {} task(s) on topic {}: {}",
                        items.size(), worker.topicName, t.getMessage());
                }
            } finally {
                boolean fatal;
                lock.lock();
                try {
                    stragglers -= items.size();
                    fatal = stragglerFatal != null;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
                if (fatal) {
                    worker.wakeAll();
                } else if (mayHaveReadied) {
                    worker.wake();
                }
                worker.inFlight.addAndGet(-items.size());
            }
        }
    }

    /**
     * Whether committing these tasks can have made others claimable: the next task of a {@code SINGULAR} key,
     * or a task returned to the queue. An idle slot has already seen an empty FIFO queue otherwise.
     */
    private boolean mayHaveReadied(List<Item<T>> items) {
        if (!engine.protocol.isFifoHint(worker.topicId)) {
            return true;
        }
        for (Item<T> item : items) {
            if (!(item.batch().decisions[item.index()] instanceof Decision.Success)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Drops what a split batch holds for tasks about to be settled. The batch lives until its last straggler
     * finishes, which may take hours, and must not keep the payloads and results of the others alive that long.
     */
    private void forget(List<Item<T>> items) {
        lock.lock();
        try {
            for (Item<T> item : items) {
                Batch<T> batch = item.batch();
                if (!batch.split) {
                    continue;
                }
                int i = item.index();
                batch.handles[i] = null;
                batch.threads[i] = null;
                batch.decisions[i] = EngineSupport.MISSING_DECISION;
                if (!batch.runs.isEmpty()) {
                    batch.runs.remove(batch.rows.get(i).taskId());
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Commits finished tasks, and claims up to {@code claimLimit} tasks with them when possible. */
    private DecisionCommitter.NextBatch settle(List<Item<T>> items, int claimLimit) {
        int n = items.size();
        List<PostgresProtocol.ClaimedRow> rows = new ArrayList<>(n);
        @Nullable ActiveTaskHandle<T>[] handles = null;
        try {
            @SuppressWarnings("unchecked")
            @Nullable ActiveTaskHandle<T>[] created = (@Nullable ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[n];
            handles = created;
            Decision[] decisions = new Decision[n];
            long[] durationNanos = engine.eventsEnabled ? new long[n] : null;
            Map<Long, TaskEvent.Run> runs = engine.eventsEnabled ? HashMap.newHashMap(n) : Map.of();
            for (int i = 0; i < n; i++) {
                Item<T> item = items.get(i);
                Batch<T> batch = item.batch();
                PostgresProtocol.ClaimedRow row = item.row();
                rows.add(row);
                handles[i] = batch.handles[item.index()];
                decisions[i] = worker.executor.classifyDecision(batch.decisions[item.index()]);
                long[] batchDurations = batch.durationNanos;
                if (durationNanos != null && batchDurations != null) {
                    durationNanos[i] = batchDurations[item.index()];
                }
                TaskEvent.Run run = batch.runs.get(row.taskId());
                if (run != null) {
                    runs.put(row.taskId(), run);
                }
            }
            forget(items);
            if (!worker.gates.isEmpty()) {
                worker.gates.batchFinished(n);
            }
            // If fenced while executing, drop immediately: do not hammer an unreachable database
            if (engine.healthReporter.isFenced() || engine.closed.get()) {
                return DecisionCommitter.NextBatch.NONE;
            }
            return worker.committer.commitDecisionsWithFallback(
                rows, handles, decisions, claimLimit, runs, durationNanos, null);
        } finally {
            if (handles != null) {
                VardeException uncommitted = null;
                for (ActiveTaskHandle<T> h : handles) {
                    if (h != null && !h.stagedPushes().isEmpty()) {
                        if (uncommitted == null) {
                            uncommitted = new VardeException("Staged push was not committed");
                        }
                        h.closeStagedPushes(uncommitted);
                    }
                }
            }
            // Tracked until the commit returns, so orphan reconciliation never races a slow commit
            worker.untrackClaimed(rows);
        }
    }
}
