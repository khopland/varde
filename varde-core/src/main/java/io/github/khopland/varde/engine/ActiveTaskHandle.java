package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Signal;
import io.github.khopland.varde.SignalRef;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeObserver;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.jspecify.annotations.Nullable;

/** A claimed task, from its claim until its decision has committed. This is the {@link Task} that handlers see. */
final class ActiveTaskHandle<T> implements Task<T> {

    static final int MAX_PROGRESS_DETAIL = 200;

    private final VardeEngine engine;
    private final String topic;
    final ClaimedRow row;
    /** The node id that claimed it; this node may have got a new one since. */
    final long node;
    final TaskEvent.@Nullable Run run;
    final BatchDeadline deadline;
    final TaskStaging<T> staging;
    /** Set by the worker before the handler runs. */
    @Nullable T payload;
    volatile Map<Class<?>, Object> contexts = Map.of();
    /** Set by the worker; saves the cursor. */
    @Nullable Committer<T> committer;
    /** What the attempt came to; null while it runs. */
    volatile @Nullable Decision decision;
    volatile long durationNanos;
    private volatile @Nullable String step;
    private volatile boolean cancelRequested;
    /**
     * This node has claimed the task again, or another one with its id, so a failover has lost this one or its claim. The new
     * claim may look the same to the database, so nothing but this stops what the handler still saves.
     */
    volatile boolean replaced;
    /** Its commit did not take, or a failover may have undone it, so the database may still have it running here. */
    volatile boolean lost;
    /** What the handler last said with {@link #reportProgress}; the heartbeat sends it. */
    private volatile @Nullable TaskProgress progress;

    // guarded by this
    /** The names of the signals that the handler has looked at. */
    private Set<String> readSignals = Set.of();
    private @Nullable Thread thread;
    private boolean interruptOnCancel;
    private boolean separateThread;
    private boolean interrupted;
    private boolean interruptedForForcedStop;
    private boolean interruptedForDeadline;

    /** Threads that have the execution scope open; it opens once per thread. */
    private final Set<Thread> scopeThreads;

    ActiveTaskHandle(
        VardeEngine engine, String topic, ClaimedRow row, long node, TaskEvent.@Nullable Run run, BatchDeadline deadline
    ) {
        this.engine = engine;
        this.topic = topic;
        this.row = row.withoutPayload();
        this.node = node;
        this.run = run;
        this.deadline = deadline;
        this.cancelRequested = row.cancelRequested();
        this.staging = new TaskStaging<>(engine, this);
        this.scopeThreads = engine.eventsEnabled ? ConcurrentHashMap.newKeySet(1) : Set.of();
    }

    /** From here on, {@code thread} is interrupted when the deadline passes, or on a cancel request if it wants that. */
    synchronized void attach(Thread thread, boolean interruptOnCancel) {
        attach(thread, interruptOnCancel, false);
    }

    /**
     * Attaches the thread running this task. Pass {@code separateThread = true} only for dedicated per-task virtual
     * threads not owned by the slot executor (so forced shutdown interrupts them once without double-interrupting
     * slot-thread handlers or post-handler {@code ClaimContext} work).
     */
    synchronized void attach(Thread thread, boolean interruptOnCancel, boolean separateThread) {
        this.thread = thread;
        this.interruptOnCancel = interruptOnCancel;
        this.separateThread = separateThread;
        if (interrupted) {
            thread.interrupt();
        } else if (separateThread && engine.lifecycle.forcedStop && !interruptedForForcedStop) {
            interruptedForForcedStop = true;
            thread.interrupt();
        } else if (deadline.isPassed()) {
            interruptedForDeadline = true;
            thread.interrupt();
        } else if (cancelRequested && interruptOnCancel) {
            thread.interrupt();
        }
    }

    synchronized void detach() {
        thread = null;
        separateThread = false;
    }

    synchronized boolean runsHere() {
        return Thread.currentThread().equals(thread);
    }

    synchronized void interrupt() {
        interrupted = true;
        if (thread != null) {
            thread.interrupt();
        }
    }

    /**
     * Interrupts a handler running on its own virtual thread at most once during a forced shutdown. Slot-thread
     * handlers are already interrupted once by {@code slots.shutdownNow()}, and post-handler commit work runs on the
     * slot thread with {@code separateThread = false}.
     */
    synchronized void interruptForForcedStop() {
        if (separateThread && thread != null && !interruptedForForcedStop) {
            interruptedForForcedStop = true;
            thread.interrupt();
        }
    }

    synchronized void requestCancel() {
        cancelRequested = true;
        if (interruptOnCancel && thread != null) {
            thread.interrupt();
        }
    }

    synchronized void interruptForDeadline() {
        if (thread != null && !interruptedForDeadline) {
            interruptedForDeadline = true;
            thread.interrupt();
        }
    }

    List<CommitHook> hooks() {
        return staging.hooks();
    }

    List<TaskStaging.Staged> staged() {
        return staging.staged();
    }

    boolean needsTransaction() {
        return staging.needsTransaction();
    }

    void beginCommit() {
        staging.beginCommit();
    }

    TaskStaging.Written takeWritten() {
        return staging.takeWritten();
    }

    void notWritten() {
        staging.notWritten();
    }

    void putBack(TaskStaging.Written written) {
        staging.putBack(written);
    }

    void close(TaskStaging.Written written) {
        staging.close(written);
    }

    void closeStaged(@Nullable Throwable error) {
        staging.closeStaged(error);
    }

    /** What the attempt came to, whose handler gave {@code decision}. It may have finished the task itself. */
    Decision ended(Decision decision) {
        return staging.ended(decision);
    }

    TaskStaging.@Nullable Completion completion() {
        return staging.completion();
    }

    @Nullable String step() {
        return step;
    }

    Map<String, String> systemMeta() {
        return EngineSupport.visible(row.systemMeta());
    }

    @Override
    public void recordOutcomeStep(String stepName) {
        this.step = Objects.requireNonNull(stepName, "stepName");
    }

    @Override
    public <C> Optional<C> findContext(Class<C> type) {
        return Optional.ofNullable(type.cast(contexts.get(Objects.requireNonNull(type, "type"))));
    }

    @Override
    public @Nullable Long batchId() {
        return row.batchId();
    }

    @Override
    public @Nullable BatchSummary batchSummary() {
        return row.systemMeta().isEmpty() ? null : BatchSummary.fromSystemMeta(row.systemMeta());
    }

    @Override
    public @Nullable Instant scheduledFor() {
        String time = row.systemMeta().get(EncodedPusher.SCHEDULED_FOR);
        return time != null ? Instant.parse(time) : null;
    }

    @Override
    public String idempotencyKey() {
        String firstRun = row.systemMeta().get("first_run");
        return firstRun != null ? topic() + ":" + firstRun : Task.super.idempotencyKey();
    }

    @Override
    public @Nullable Long revivedFrom() {
        String id = row.systemMeta().get("revived_from");
        return id != null ? Long.valueOf(id) : null;
    }

    @Override
    public VardeObserver.Scope openScope() {
        Thread current = Thread.currentThread();
        if (!engine.eventsEnabled || !scopeThreads.add(current)) {
            return VardeObserver.Scope.NOOP;
        }
        VardeObserver.Scope scope = engine.observed(VardeObserver.Scope.NOOP,
            () -> engine.config.observer().openExecutionScope(this, systemMeta()));
        return new VardeObserver.Scope() {
            @Override
            public void onError(Throwable error) {
                scope.onError(error);
            }

            @Override
            public void close() {
                scopeThreads.remove(current);
                scope.close();
            }
        };
    }

    @Override
    public VardeObserver.Scope openStepScope(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
        return engine.eventsEnabled
            ? engine.observed(VardeObserver.Scope.NOOP, () -> engine.config.observer().openStepScope(topic, stepName))
            : VardeObserver.Scope.NOOP;
    }

    @Override
    public long id() {
        return row.taskId();
    }

    @Override
    public String topic() {
        return topic;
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
        return cancelRequested;
    }

    @Override
    public boolean isShuttingDown() {
        return engine.isStopping();
    }

    @Override
    public @Nullable String cursor() {
        return row.systemMeta().get("cursor");
    }

    @Override
    public void saveCursor(String cursor) {
        staging.saveCursor(cursor);
    }

    @Override
    public <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        return staging.once(step, type, action);
    }

    @Override
    public <S> Signal<S> signal(SignalRef<S> signal) {
        return Signals.read(this, signal, engine);
    }

    synchronized void markRead(SignalRef<?> signal) {
        if (readSignals.isEmpty()) {
            readSignals = new HashSet<>();
        }
        readSignals.add(signal.name());
    }

    synchronized boolean hasRead(SignalRef<?> signal) {
        return readSignals.contains(signal.name());
    }

    @Override
    public void complete() {
        staging.complete();
    }

    @Override
    public Instant deadline() {
        return deadline.instant();
    }

    @Override
    public Instant extendDeadline(Duration atLeast) {
        return deadline.extend(atLeast);
    }

    @Override
    public void reportProgress(int percent, @Nullable String detail) {
        String text = detail;
        if (text != null) {
            text = text.replace('\0', ' ');
            if (text.length() > MAX_PROGRESS_DETAIL) {
                text = text.substring(0, MAX_PROGRESS_DETAIL);
            }
        }
        progress = new TaskProgress(percent, text, engine.now());
    }

    @Override
    public @Nullable TaskProgress progress() {
        return progress;
    }

    @Override
    public void onCommit(CommitHook hook) {
        staging.onCommit(hook);
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        pushAll(List.of(Objects.requireNonNull(draft, "draft")));
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        staging.pushAll(drafts);
    }
}
