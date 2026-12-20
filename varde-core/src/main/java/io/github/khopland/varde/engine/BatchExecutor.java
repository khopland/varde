package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;

import io.github.khopland.varde.BatchContext;
import io.github.khopland.varde.BatchContextRegistration;
import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;

import org.jspecify.annotations.Nullable;

/**
 * Runs a claimed batch through a topic's handler and commits the decisions. No connection is held while
 * the handler runs.
 */
final class BatchExecutor<T> {

    private final TopicWorker<T> worker;
    private final VardeEngine engine;

    BatchExecutor(TopicWorker<T> worker, VardeEngine engine) {
        this.worker = worker;
        this.engine = engine;
    }

    /** Runs {@code rows} and commits their decisions, claiming the next batch with them when it can. */
    DecisionCommitter.NextBatch executeAndFinish(List<PostgresProtocol.ClaimedRow> rows, int claimLimit) {
        Batch batch = null;
        boolean gateReleased = worker.gates.isEmpty();
        try {
            batch = new Batch(rows, worker.emitClaimed(rows));
            batch.createHandles();
            TopicWorker.dropPayloads(rows);
            if (batch.runnableCount > 0) {
                batch.runHandlers();
            }
            if (!gateReleased) {
                gateReleased = true;
                worker.gates.batchFinished(rows.size());
            }
            return batch.commit(claimLimit);
        } finally {
            if (!gateReleased) {
                worker.gates.batchFinished(rows.size());
            }
            if (batch != null) {
                batch.closeStagedPushes();
            }
            try {
                if (batch != null) {
                    closeContexts(batch.activeContexts, batch.fatal);
                }
            } finally {
                // M-10: Keep claimed rows tracked until AFTER DB commit returns so orphan reconciliation never races slow commits
                worker.untrackClaimed(rows);
            }
        }
    }

    /** One claimed batch on its way through the handler. */
    private final class Batch {
        final List<PostgresProtocol.ClaimedRow> rows;
        final Map<Long, TaskEvent.Run> runs;
        final int n;
        final BatchDeadline deadline;
        final @Nullable ActiveTaskHandle<T>[] handles;
        final Decision[] decisions;
        final long @Nullable [] durationNanos;
        int runnableCount;
        int firstRunnable = -1;
        @Nullable BatchContext @Nullable [] activeContexts;
        @Nullable List<Task<T>> contextTasks;
        @Nullable Error fatal;

        @SuppressWarnings("unchecked")
        Batch(List<PostgresProtocol.ClaimedRow> rows, Map<Long, TaskEvent.Run> runs) {
            this.rows = rows;
            this.runs = runs;
            this.n = rows.size();
            this.deadline = new BatchDeadline(worker.options.batchDeadline(), InstantSource.system());
            this.handles = (@Nullable ActiveTaskHandle<T>[]) new ActiveTaskHandle<?>[n];
            this.decisions = new Decision[n];
            this.durationNanos = engine.eventsEnabled ? new long[n] : null;
        }

        /** Decodes each payload into a handle; a task that cannot be decoded is dead-lettered without running. */
        void createHandles() {
            boolean interruptOnCancel = worker.singleHandler != null || n == 1;
            for (int i = 0; i < n; i++) {
                PostgresProtocol.ClaimedRow row = rows.get(i);
                Throwable injected = engine.injectedFailure(worker.topicName);
                if (injected != null) {
                    // VardeTester.failNext: fail this execution as if the handler had thrown, without running it
                    decisions[i] = Decision.retry(injected);
                    continue;
                }
                try {
                    T payload = row.payload() != null ? worker.codec.decode(row.payload(), row.contentType()) : null;
                    ActiveTaskHandle<T> handle = new ActiveTaskHandle<>(
                        engine, row, worker.topicName, payload, deadline, interruptOnCancel);
                    handles[i] = handle;
                    if (firstRunnable < 0) {
                        firstRunnable = i;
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
        }

        void runHandlers() {
            DeadlineGuard deadlineGuard = armDeadline(deadline, handles);
            try {
                if (worker.batchContexts.length == 0 || openContexts()) {
                    TaskHandler<T> single = worker.singleHandler;
                    BatchHandler<T> batchHandler = worker.batchHandler;
                    if (single != null) {
                        runEach(single);
                    } else if (batchHandler != null) {
                        runBatch(batchHandler);
                    }
                    if (activeContexts != null && contextTasks != null && fatal == null) {
                        applyContexts(activeContexts, contextTasks);
                    }
                }
            } finally {
                deadlineGuard.close();
                for (ActiveTaskHandle<T> h : handles) {
                    if (h != null) {
                        engine.activeTasks.remove(h.id());
                    }
                }
                if (!engine.closed.get()) {
                    // Clear any deadline, cancel, or forced-stop interrupt so decisions can commit during FORCED_STOP_GRACE
                    Thread.interrupted();
                }
            }
        }

        private List<Task<T>> runnableTasks() {
            List<Task<T>> tasks = new ArrayList<>(runnableCount);
            for (ActiveTaskHandle<T> h : handles) {
                if (h != null) {
                    tasks.add(h);
                }
            }
            return Collections.unmodifiableList(tasks);
        }

        private void attachForDeadline(Thread current) {
            for (ActiveTaskHandle<T> h : handles) {
                if (h != null) {
                    h.attachThreadForDeadline(current);
                }
            }
        }

        private void detach() {
            for (ActiveTaskHandle<T> h : handles) {
                if (h != null) {
                    h.detachThread();
                }
            }
        }

        /** Creates the topic's batch contexts; on failure every runnable task gets the failure and nothing runs. */
        private boolean openContexts() {
            BatchContextRegistration<?>[] registrations = worker.batchContexts;
            List<Task<T>> tasks = runnableTasks();
            contextTasks = tasks;
            @Nullable BatchContext[] contexts = new BatchContext[registrations.length];
            activeContexts = contexts;
            Map<Class<?>, Object> bound = HashMap.newHashMap(registrations.length * 2);
            Thread current = Thread.currentThread();
            attachForDeadline(current);
            try {
                for (int c = 0; c < registrations.length; c++) {
                    BatchContextRegistration<?> reg = registrations[c];
                    BatchContext ctx = reg.create(worker.topicName, tasks);
                    contexts[c] = ctx;
                    for (Class<?> type : reg.types()) {
                        bound.put(type, ctx);
                    }
                }
                Map<Class<?>, Object> immutableBound = Map.copyOf(bound);
                for (ActiveTaskHandle<T> h : handles) {
                    if (h != null) {
                        h.bindBatchContexts(immutableBound);
                    }
                }
                return true;
            } catch (Throwable t) {
                Decision d = failure(t, deadline, current);
                for (int i = 0; i < n; i++) {
                    if (handles[i] != null) {
                        decisions[i] = d;
                    }
                }
                if (EngineSupport.isFatalError(t)) {
                    fatal = (Error) t;
                }
                return false;
            } finally {
                detach();
            }
        }

        /**
         * Runs a {@link TaskHandler} for every runnable task in parallel on virtual threads, without a per-batch
         * executor: the first runs on this thread, the rest on fresh virtual threads writing into their own slots.
         */
        private void runEach(TaskHandler<T> handler) {
            ActiveTaskHandle<T> first = Objects.requireNonNull(handles[firstRunnable]);
            if (runnableCount == 1) {
                fatal = runOne(handler, first, firstRunnable, deadline, decisions, durationNanos);
                return;
            }
            CountDownLatch latch = new CountDownLatch(runnableCount - 1);
            Thread[] spawned = new Thread[runnableCount - 1];
            AtomicReference<@Nullable Error> parallelFatal = new AtomicReference<>();
            int spawnedCount = 0;
            for (int i = 0; i < n; i++) {
                ActiveTaskHandle<T> h = handles[i];
                if (h == null || i == firstRunnable) {
                    continue;
                }
                int slot = i;
                Thread vt = worker.handlerThreads.newThread(() -> {
                    try {
                        Error e = runOne(handler, h, slot, deadline, decisions, durationNanos);
                        if (e != null) {
                            parallelFatal.compareAndSet(null, e);
                        }
                    } finally {
                        latch.countDown();
                    }
                });
                spawned[spawnedCount++] = vt;
                vt.start();
            }
            Error localFatal = runOne(handler, first, firstRunnable, deadline, decisions, durationNanos);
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

        /** Runs a {@link BatchHandler} once for every runnable task. */
        private void runBatch(BatchHandler<T> handler) {
            List<ActiveTaskHandle<T>> running = new ArrayList<>(runnableCount);
            for (ActiveTaskHandle<T> h : handles) {
                if (h != null) {
                    running.add(h);
                }
            }
            List<Task<T>> tasks = contextTasks != null ? contextTasks : Collections.unmodifiableList(new ArrayList<>(running));
            long t0 = durationNanos != null ? System.nanoTime() : 0L;
            Thread current = Thread.currentThread();
            for (ActiveTaskHandle<T> h : running) {
                h.attachThread(current);
            }
            VardeObserver.Scope scope = engine.safeOpenBatchScope(worker.topicName, running);
            try (scope) {
                Map<Long, Decision> returned;
                try {
                    returned = TopicScope.callWithOwner(engine, () -> handler.handle(tasks));
                } catch (Throwable t) {
                    engine.safeScopeError(scope, t);
                    throw t;
                }
                for (int i = 0; i < n; i++) {
                    ActiveTaskHandle<T> h = handles[i];
                    if (h == null) {
                        continue;
                    }
                    Decision d = returned.get(h.id());
                    if (d instanceof Decision.Retry r && r.cause() instanceof InterruptedException) {
                        if (h.isCancelRequested()) {
                            d = Decision.cancelled();
                        } else if (deadline.isPassed()) {
                            d = classifyFailure(new VardeException(deadline.exceededMessage(), r.cause()));
                        }
                    }
                    decisions[i] = d != null ? d : Decision.success();
                }
            } catch (Throwable t) {
                for (int i = 0; i < n; i++) {
                    ActiveTaskHandle<T> h = handles[i];
                    if (h != null && decisions[i] == null) {
                        decisions[i] = taskFailure(h, t, deadline, current);
                    }
                }
                if (EngineSupport.isFatalError(t)) {
                    fatal = (Error) t;
                }
            } finally {
                for (ActiveTaskHandle<T> h : running) {
                    h.detachThread();
                }
                if (durationNanos != null) {
                    long batchDur = System.nanoTime() - t0;
                    for (int i = 0; i < n; i++) {
                        if (handles[i] != null) {
                            durationNanos[i] = batchDur;
                        }
                    }
                }
            }
        }

        /** Lets each batch context override decisions; a failure here applies to every runnable task. */
        private void applyContexts(@Nullable BatchContext[] contexts, List<Task<T>> tasks) {
            if (!deadline.isPassed() && !worker.isStopping()) {
                // Clear any per-task cancel interrupt from the first slot before batch post-processing
                Thread.interrupted();
            }
            Map<Long, Decision> decisionMap = LinkedHashMap.newLinkedHashMap(runnableCount);
            Map<Long, Integer> slotById = HashMap.newHashMap(runnableCount);
            for (int i = 0; i < n; i++) {
                ActiveTaskHandle<T> h = handles[i];
                if (h != null) {
                    Decision classified = decisions[i] != null ? classifyDecision(decisions[i]) : Decision.success();
                    decisions[i] = classified;
                    decisionMap.put(h.id(), classified);
                    slotById.put(h.id(), i);
                }
            }
            Thread current = Thread.currentThread();
            attachForDeadline(current);
            try {
                Map<Long, Decision> unmodifiableDecisions = Collections.unmodifiableMap(decisionMap);
                for (BatchContext ctx : contexts) {
                    if (ctx == null) {
                        continue;
                    }
                    Map<Long, Decision> overrides = ctx.apply(tasks, unmodifiableDecisions);
                    if (overrides == null || overrides.isEmpty()) {
                        continue;
                    }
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
            } catch (Throwable t) {
                Decision d = failure(t, deadline, current);
                for (int i = 0; i < n; i++) {
                    if (handles[i] != null) {
                        decisions[i] = decisions[i] != null ? Decision.merge(decisions[i], d) : d;
                    }
                }
                if (EngineSupport.isFatalError(t)) {
                    fatal = (Error) t;
                }
            } finally {
                detach();
            }
        }

        /** Classifies the decisions and commits them, unless the node is fenced or closed. */
        DecisionCommitter.NextBatch commit(int claimLimit) {
            Error fatalError = fatal;
            if (fatalError != null) {
                // H-A: a task left without a decision (skipped after a fatal sibling error) must retry, never succeed
                Decision abortRetry = Decision.retryUncounted(
                    Duration.ZERO, new VardeException("Aborted due to fatal error on sibling task"));
                for (int i = 0; i < n; i++) {
                    if (decisions[i] == null) {
                        decisions[i] = abortRetry;
                    }
                }
            }
            // If fenced while executing, drop immediately: do NOT hammer an unreachable DB
            if (engine.healthReporter.isFenced() || engine.closed.get()) {
                if (fatalError != null) {
                    throw fatalError;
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
            DecisionCommitter.NextBatch next = worker.committer.commitDecisionsWithFallback(
                rows, handles, decisions, claimLimit, runs, durationNanos, activeContexts);
            if (fatalError != null) {
                if (!next.rows().isEmpty()) {
                    worker.releasePrefetchedOnDrain(next.rows());
                }
                throw fatalError;
            }
            return next;
        }

        void closeStagedPushes() {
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
                        worker.batchContexts[c].name(), worker.topicName, t.getMessage());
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
        return switch (worker.options.retryPolicy().classify(cause)) {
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
     * The decision for {@code t} thrown on {@code current}: an interrupt after the batch deadline passed
     * becomes a deadline failure, anything else is classified as it is.
     */
    private Decision failure(Throwable t, BatchDeadline deadline, Thread current) {
        if (deadline.isPassed() && (t instanceof InterruptedException || current.isInterrupted())) {
            return classifyFailure(new VardeException(deadline.exceededMessage(), t));
        }
        return classifyFailure(t);
    }

    /** As {@link #failure}, but an interrupt of a task whose cancellation was requested cancels it. */
    private Decision taskFailure(ActiveTaskHandle<T> handle, Throwable t, BatchDeadline deadline, Thread current) {
        if (handle.isCancelRequested() && (t instanceof InterruptedException || current.isInterrupted())) {
            return Decision.cancelled();
        }
        return failure(t, deadline, current);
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
                engine.safeScopeError(scope, t);
                throw t;
            }
            if (d instanceof Decision.Retry r && r.cause() != null) {
                engine.safeScopeError(scope, r.cause());
            } else if (d instanceof Decision.DeadLetter dl && dl.cause() != null) {
                engine.safeScopeError(scope, dl.cause());
            }
            decisions[slotIdx] = d;
            return null;
        } catch (Throwable t) {
            decisions[slotIdx] = taskFailure(handle, t, batchDeadline, current);
            return EngineSupport.isFatalError(t) ? (Error) t : null;
        } finally {
            handle.detachThread();
            if (durationNanos != null) {
                durationNanos[slotIdx] = System.nanoTime() - t0;
            }
        }
    }
}
