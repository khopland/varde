package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.FailureLogs;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.TypeRef;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import io.github.khopland.varde.extension.TaskLog;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.Nullable;

/** A claimed task, from its claim until its decision has committed. This is the {@link Task} that handlers see. */
final class ActiveTaskHandle<T> implements Task<T> {

    /** A push that waits for the task's success, with the observer scope to close then. */
    record Staged(PushPath.Prepared push, VardeObserver.PushScope scope) {}

    static final int MAX_PROGRESS_DETAIL = 200;

    private final VardeEngine engine;
    private final String topic;
    final ClaimedRow row;
    /** The node id that claimed it; this node may have got a new one since. */
    final long node;
    final TaskEvent.@Nullable Run run;
    final BatchDeadline deadline;
    /** Set by the worker before the handler runs. */
    @Nullable T payload;
    volatile Map<Class<?>, Object> contexts = Map.of();
    /** Set by the worker; saves the cursor. */
    @Nullable Committer<T> committer;
    /** Held while a cursor or the result of a step is saved. What other threads stage meanwhile has to wait. */
    private final ReentrantLock saving = new ReentrantLock();
    /** What the attempt came to; null while it runs. */
    volatile @Nullable Decision decision;
    volatile long durationNanos;
    /** What it logs; null if that is not kept. */
    final @Nullable AttemptLog log;
    /** What a batch handler logs that belongs to no task in particular. */
    volatile @Nullable AttemptLog batchLog;
    private volatile @Nullable String step;
    private volatile boolean cancelRequested;
    /** This node has claimed another task with the same id, so a failover has lost this one or its claim. */
    volatile boolean replaced;
    /** Its commit did not take, so the database may still have it running here. */
    volatile boolean lost;
    /** What the handler last said with {@link #reportProgress}; the heartbeat sends it. */
    private volatile @Nullable TaskProgress progress;

    // guarded by this
    private @Nullable Thread thread;
    private boolean interruptOnCancel;
    private boolean interrupted;
    private boolean interruptedForDeadline;
    private final List<CommitHook> hooks = new ArrayList<>(0);
    private final List<Staged> staged = new ArrayList<>(0);
    private int stagedByHandler = -1;
    private @Nullable OnceResults once;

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
        FailureLogs logs = engine.config.failureLogs();
        this.log = logs != null ? new AttemptLog(logs) : null;
        this.scopeThreads = engine.eventsEnabled ? ConcurrentHashMap.newKeySet(1) : Set.of();
    }

    /** From here on, {@code thread} is interrupted when the deadline passes, or on a cancel request if it wants that. */
    synchronized void attach(Thread thread, boolean interruptOnCancel) {
        this.thread = thread;
        this.interruptOnCancel = interruptOnCancel;
        if (interrupted) {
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

    synchronized List<CommitHook> hooks() {
        return List.copyOf(hooks);
    }

    synchronized List<Staged> staged() {
        return List.copyOf(staged);
    }

    synchronized boolean needsTransaction() {
        return !hooks.isEmpty() || !staged.isEmpty();
    }

    /** Before each attempt to commit: drops what commit hooks staged in an attempt that rolled back. */
    void beginCommit() {
        List<Staged> dropped;
        synchronized (this) {
            if (stagedByHandler < 0) {
                stagedByHandler = staged.size();
            }
            List<Staged> tail = staged.subList(stagedByHandler, staged.size());
            dropped = List.copyOf(tail);
            tail.clear();
        }
        dropped.forEach(s -> engine.pushes.close(s.scope, new VardeException("Staged push rolled back")));
    }

    /** What a handler staged, which a saved cursor has written. */
    record Written(List<CommitHook> hooks, List<Staged> staged) {}

    /** After a cursor was saved: what was staged so far must not be written again. */
    synchronized Written takeWritten() {
        Written written = new Written(List.copyOf(hooks), List.copyOf(staged));
        hooks.clear();
        staged.clear();
        stagedByHandler = -1;
        return written;
    }

    /** After a cursor could not be saved: everything still waits, but for what the hooks staged. */
    void notWritten() {
        beginCommit();
        synchronized (this) {
            stagedByHandler = -1;
        }
    }

    /** The transaction that the cursor was saved in rolled back. */
    synchronized void putBack(Written written) {
        hooks.addAll(0, written.hooks);
        staged.addAll(0, written.staged);
    }

    void close(Written written) {
        written.staged.forEach(s -> engine.pushes.close(s.scope, null));
    }

    /** Closes the scopes of the staged pushes, once. */
    void closeStaged(@Nullable Throwable error) {
        List<Staged> open;
        synchronized (this) {
            open = List.copyOf(staged);
            staged.clear();
        }
        open.forEach(s -> engine.pushes.close(s.scope, error));
    }

    /** What is stored with this attempt if it fails with {@code cause}, besides the error. */
    String stored(Throwable cause) {
        FailureLogs logs = engine.config.failureLogs();
        return AttemptLog.stored(cause, logs, logs != null ? AttemptLog.last(logs, log, batchLog) : List.of());
    }

    @Nullable String step() {
        return step;
    }

    Map<String, String> systemMeta() {
        return OnceResults.hide(row.systemMeta());
    }

    @Override
    public void recordOutcomeStep(String stepName) {
        this.step = Objects.requireNonNull(stepName, "stepName");
    }

    @Override
    public <C> Optional<C> findContext(Class<C> type) {
        if (type == ExtensionStore.Claim.class) { // this way, a task that an interceptor has wrapped has it too
            return Optional.of(type.cast(new ExtensionStore.Claim(row.claim())));
        }
        if (type == TaskLog.class) {
            return Optional.ofNullable(type.cast(log));
        }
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
        // The name that the topic had when the task was pushed, or for a renamed topic the first one it had
        String name = Objects.requireNonNullElseGet(row.systemMeta().get("key_topic"),
            () -> engine.firstNames.getOrDefault(topic, topic));
        return name + (firstRun != null ? ":" + firstRun : Task.super.idempotencyKey().substring(topic.length()));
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
        if (Objects.requireNonNull(cursor, "cursor").indexOf('\0') >= 0) {
            throw new IllegalArgumentException("Postgres can't store the character 0 in a cursor");
        }
        checkMaySave("saveCursor");
        saving.lock();
        try {
            EngineTestHooks.reached("before saveCursor(\"%s\")", cursor);
            Objects.requireNonNull(committer, "committer").saveCursor(this, cursor);
            EngineTestHooks.reached("after saveCursor(\"%s\")", cursor);
        } finally {
            saving.unlock();
        }
    }

    private void checkMaySave(String method) {
        // The transaction that runs the hook has locked the task, and would wait for this one
        String refusal = TopicScope.stagingRefusal();
        if (refusal != null || decision != null) {
            throw new IllegalStateException(
                "task." + method + " can't be called " + (refusal != null ? refusal : "after the attempt has ended"));
        }
    }

    private synchronized OnceResults onceResults() {
        if (once == null) {
            once = new OnceResults(row.systemMeta().get(OnceResults.KEY));
        }
        return once;
    }

    @Override
    @SuppressWarnings("NullAway") // null is what the action gave, so R allows it
    public <R extends @Nullable Object, X extends Throwable> R once(
        String step, TypeRef<R> type, ScopedValue.CallableOp<? extends R, X> action
    ) throws X {
        Objects.requireNonNull(action, "action");
        if (Objects.requireNonNull(step, "step").isBlank() || step.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("The name of a step must not be blank or have the character 0");
        }
        checkMaySave("once");
        PayloadCodec<R> codec = engine.pushes.codec(topic, type);
        OnceResults results = onceResults();
        String earlier = results.begin(step);
        if (earlier != null) {
            return OnceResults.decode(step, codec, earlier);
        }
        try {
            EngineTestHooks.reached("before the action of once(\"%s\")", step);
            R result = action.call();
            String encoded = OnceResults.encode(codec, result);
            saving.lock();
            try {
                checkMaySave("once");
                EngineTestHooks.reached("after the action of once(\"%s\"), before its result was saved", step);
                Objects.requireNonNull(committer, "committer").saveOnce(this, results, step, encoded);
                EngineTestHooks.reached("after the result of once(\"%s\") was saved", step);
            } finally {
                saving.unlock();
            }
            return result;
        } finally {
            results.end(step);
        }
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
        Objects.requireNonNull(hook, "hook");
        stage("onCommit", () -> hooks.add(hook));
    }

    /**
     * Adds to what commits with the task. A thread that the handler has left behind can't: nobody may commit it any more. What
     * runs on behalf of the commit itself can.
     */
    private void stage(String method, Runnable add) {
        // A hook is part of the save that has the lock, and so are the threads that it waits for
        boolean waits = TopicScope.stagingRefusal() == null;
        if (waits) {
            saving.lock();
        }
        try {
            synchronized (this) {
                if (decision != null && !Committer.isCommitting()) {
                    throw new IllegalStateException("task." + method + " can't be called after the attempt has ended: wait for"
                        + " the threads of a handler before it returns");
                }
                add.run();
            }
        } finally {
            if (waits) {
                saving.unlock();
            }
        }
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        pushAll(List.of(Objects.requireNonNull(draft, "draft")));
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        if (Objects.requireNonNull(drafts, "drafts").isEmpty()) {
            return;
        }
        PushContext origin = new PushContext(row.taskId(), row.rootId() != null ? row.rootId() : row.taskId());
        List<TaskDraft<C>> intercepted = engine.pushes.intercept(List.copyOf(drafts), origin, row.headers());
        VardeObserver.PushScope scope = engine.pushes.openScope(intercepted.getFirst().topicName());
        scope.detachScope();
        try {
            PushPath.Prepared push = engine.pushes.prepare(intercepted, origin, row.batchId(), scope.systemMeta());
            stage("push", () -> staged.add(new Staged(push, scope)));
        } catch (Throwable t) {
            engine.pushes.close(scope, t);
            throw t;
        }
    }
}
