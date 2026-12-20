package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor;

import org.jspecify.annotations.Nullable;

// -----------------------------------------------------------------------
// Active task handle
// -----------------------------------------------------------------------
final class ActiveTaskHandle<T> implements Task<T> {

    private final VardeEngine engine;
    final PostgresProtocol.ClaimedRow row;
    final String topicName;
    final @Nullable T payload;
    final BatchDeadline batchDeadline;
    final boolean interruptOnCancel;
    final AtomicBoolean cancelRequested = new AtomicBoolean();
    private volatile @Nullable Set<Thread> scopeOpenThreads;
    private final Object threadLock = new Object();
    private @Nullable Thread runningThread;
    private boolean interruptThreadOnCancel;
    private boolean interruptedForDeadline;
    private volatile @Nullable List<CommitHook> hooks;
    private volatile @Nullable List<PushPath.StagedPush<?>> staged;
    private volatile @Nullable Map<Class<?>, Object> batchContexts;
    private volatile @Nullable String outcomeStep;

    ActiveTaskHandle(
        VardeEngine engine,
        PostgresProtocol.ClaimedRow row,
        String topicName,
        @Nullable T payload,
        BatchDeadline batchDeadline,
        boolean interruptOnCancel
    ) {
        this.engine = engine;
        // The decoded payload is what the handler needs; the encoded bytes would double it for the whole run
        this.row = row.withoutPayload();
        this.topicName = topicName;
        this.payload = payload;
        this.batchDeadline = batchDeadline;
        this.interruptOnCancel = interruptOnCancel;
    }

    void attachThread(Thread thread) {
        synchronized (threadLock) {
            runningThread = thread;
            interruptThreadOnCancel = interruptOnCancel;
            if (batchDeadline.isPassed()) {
                interruptedForDeadline = true;
                thread.interrupt();
            } else if (cancelRequested.get() && interruptOnCancel) {
                thread.interrupt();
            }
        }
    }

    void attachThreadForDeadline(Thread thread) {
        synchronized (threadLock) {
            runningThread = thread;
            interruptThreadOnCancel = false;
            if (batchDeadline.isPassed()) {
                interruptedForDeadline = true;
                thread.interrupt();
            }
        }
    }

    void bindBatchContexts(Map<Class<?>, Object> contexts) {
        this.batchContexts = contexts;
    }

    @Override
    public void recordOutcomeStep(String stepName) {
        this.outcomeStep = Objects.requireNonNull(stepName, "stepName");
    }

    @Nullable String outcomeStep() {
        return outcomeStep;
    }

    @Override
    public <C> Optional<C> findContext(Class<C> type) {
        Objects.requireNonNull(type, "type");
        Map<Class<?>, Object> contexts = this.batchContexts;
        if (contexts == null) {
            return Optional.empty();
        }
        Object ctx = contexts.get(type);
        return ctx != null ? Optional.of(type.cast(ctx)) : Optional.empty();
    }

    void detachThread() {
        synchronized (threadLock) {
            runningThread = null;
            interruptThreadOnCancel = false;
        }
    }

    void markCancelRequested() {
        cancelRequested.set(true);
        synchronized (threadLock) {
            Thread t = runningThread;
            if (t != null && interruptThreadOnCancel) {
                t.interrupt();
            }
        }
    }

    /**
     * Interrupts the thread working on this task because its deadline has passed, once: the deadline sweep
     * comes by again, and a handler that is cleaning up after the first interrupt must not get another.
     */
    void interruptForDeadline() {
        synchronized (threadLock) {
            Thread t = runningThread;
            if (t != null && !interruptedForDeadline) {
                interruptedForDeadline = true;
                t.interrupt();
            }
        }
    }

    List<CommitHook> commitHooks() {
        List<CommitHook> h = hooks;
        return h != null ? h : List.of();
    }

    List<PushPath.StagedPush<?>> stagedPushes() {
        List<PushPath.StagedPush<?>> s = staged;
        return s != null ? s : List.of();
    }

    private List<CommitHook> writableHooks() {
        List<CommitHook> h = hooks;
        if (h == null) {
            synchronized (threadLock) {
                h = hooks;
                if (h == null) {
                    h = new CopyOnWriteArrayList<>();
                    hooks = h;
                }
            }
        }
        return h;
    }

    private List<PushPath.StagedPush<?>> writableStaged() {
        List<PushPath.StagedPush<?>> s = staged;
        if (s == null) {
            synchronized (threadLock) {
                s = staged;
                if (s == null) {
                    s = new CopyOnWriteArrayList<>();
                    staged = s;
                }
            }
        }
        return s;
    }

    private Set<Thread> scopeThreads() {
        Set<Thread> s = scopeOpenThreads;
        if (s == null) {
            synchronized (threadLock) {
                s = scopeOpenThreads;
                if (s == null) {
                    s = ConcurrentHashMap.newKeySet(2);
                    scopeOpenThreads = s;
                }
            }
        }
        return s;
    }

    int stagedPushCount() {
        List<PushPath.StagedPush<?>> s = staged;
        return s != null ? s.size() : 0;
    }

    void truncateStaged(int count) {
        List<PushPath.StagedPush<?>> s = staged;
        if (s != null) {
            VardeException rollback = null;
            while (s.size() > count) {
                PushPath.StagedPush<?> dropped = s.removeLast();
                if (rollback == null) {
                    rollback = new VardeException("Staged push rolled back");
                }
                dropped.finish(engine, rollback);
            }
        }
    }

    void closeStagedPushes(@Nullable Throwable error) {
        List<PushPath.StagedPush<?>> s = staged;
        if (s != null) {
            for (PushPath.StagedPush<?> pushed : s) {
                pushed.finish(engine, error);
            }
        }
    }

    Map<String, String> systemMeta() {
        return row.systemMeta();
    }

    @Override
    public @Nullable Long batchId() {
        return row.batchId();
    }

    @Override
    public @Nullable BatchSummary batchSummary() {
        Map<String, String> meta = row.systemMeta();
        return meta.isEmpty() ? null : BatchSummary.fromSystemMeta(meta);
    }

    @Override
    public @Nullable Long revivedFrom() {
        String raw = row.systemMeta().get("revived_from");
        if (raw == null) {
            return null;
        }
        try {
            return Long.valueOf(raw);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * Opens this task's observer scope unless it is already open on the current thread (the engine
     * opens it around a single-task handler and a batch of one, so a {@code Pipeline} step on the
     * same thread must not open a second span, while concurrent {@code Pipeline.Builder.parallel}
     * branches on distinct virtual threads each open their own thread-local scope).
     */
    @Override
    public VardeObserver.Scope openScope() {
        if (VardeObserver.NOOP.equals(engine.observer)) {
            return VardeObserver.Scope.NOOP;
        }
        Set<Thread> open = scopeThreads();
        Thread current = Thread.currentThread();
        if (!open.add(current)) {
            return VardeObserver.Scope.NOOP;
        }
        VardeObserver.Scope scope;
        try {
            scope = engine.safeOpenScope(this);
        } catch (Throwable t) {
            open.remove(current);
            throw t;
        }
        return new VardeObserver.Scope() {
            @Override
            public void onError(Throwable error) {
                scope.onError(error);
            }

            @Override
            public void close() {
                try {
                    scope.close();
                } finally {
                    open.remove(current);
                }
            }
        };
    }

    @Override
    public VardeObserver.Scope openStepScope(String stepName) {
        Objects.requireNonNull(stepName, "stepName");
        if (VardeObserver.NOOP.equals(engine.observer)) {
            return VardeObserver.Scope.NOOP;
        }
        return engine.safeOpenStepScope(topicName, stepName);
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
        return cancelRequested.get();
    }

    @Override
    public Instant deadline() {
        return batchDeadline.instant();
    }

    @Override
    public Instant extendDeadline(Duration atLeast) {
        return batchDeadline.extend(atLeast);
    }

    @Override
    public void onCommit(CommitHook hook) {
        writableHooks().add(Objects.requireNonNull(hook, "hook"));
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        Objects.requireNonNull(draft, "draft");
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        List<TaskDraft<C>> intercepted = engine.pushes.interceptPush(List.of(draft), new PushInterceptor.PushContext(row.taskId(), root));
        VardeObserver.PushScope pushScope = engine.safeOpenPushScope(draft.topicName());
        pushScope.detachScope();
        writableStaged().add(new PushPath.StagedPush<>(
            List.copyOf(intercepted), row.taskId(), root, row.batchId(), pushScope.systemMeta(), pushScope));
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return;
        }
        List<TaskDraft<C>> copy = List.copyOf(drafts);
        String firstTopic = copy.getFirst().topicName();
        for (int i = 1; i < copy.size(); i++) {
            if (!copy.get(i).topicName().equals(firstTopic)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        List<TaskDraft<C>> intercepted = engine.pushes.interceptPush(copy, new PushInterceptor.PushContext(row.taskId(), root));
        VardeObserver.PushScope pushScope = engine.safeOpenPushScope(firstTopic);
        pushScope.detachScope();
        writableStaged().add(new PushPath.StagedPush<>(
            List.copyOf(intercepted), row.taskId(), root, row.batchId(), pushScope.systemMeta(), pushScope));
    }
}
