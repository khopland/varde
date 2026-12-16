package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import io.github.khopland.varde.BatchDraft;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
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
    private volatile @Nullable List<CommitHook> hooks;
    private volatile @Nullable List<PushPath.StagedPush<?>> staged;
    private volatile @Nullable List<PushPath.StagedBatch> batches;
    private volatile @Nullable Map<Class<?>, Object> batchContexts;

    ActiveTaskHandle(
        VardeEngine engine,
        PostgresProtocol.ClaimedRow row,
        String topicName,
        @Nullable T payload,
        BatchDeadline batchDeadline,
        boolean interruptOnCancel
    ) {
        this.engine = engine;
        this.row = row;
        this.topicName = topicName;
        this.payload = payload;
        this.batchDeadline = batchDeadline;
        this.interruptOnCancel = interruptOnCancel;
    }

    void attachThread(Thread thread) {
        synchronized (threadLock) {
            runningThread = thread;
            interruptThreadOnCancel = interruptOnCancel;
            if ((cancelRequested.get() && interruptOnCancel) || batchDeadline.isPassed()) {
                thread.interrupt();
            }
        }
    }

    void attachThreadForDeadline(Thread thread) {
        synchronized (threadLock) {
            runningThread = thread;
            interruptThreadOnCancel = false;
            if (batchDeadline.isPassed()) {
                thread.interrupt();
            }
        }
    }

    void bindBatchContexts(Map<Class<?>, Object> contexts) {
        this.batchContexts = contexts;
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

    void interruptForDeadline() {
        synchronized (threadLock) {
            Thread t = runningThread;
            if (t != null) {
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

    List<PushPath.StagedBatch> stagedBatches() {
        List<PushPath.StagedBatch> b = batches;
        return b != null ? b : List.of();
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

    private List<PushPath.StagedBatch> writableBatches() {
        List<PushPath.StagedBatch> b = batches;
        if (b == null) {
            synchronized (threadLock) {
                b = batches;
                if (b == null) {
                    b = new CopyOnWriteArrayList<>();
                    batches = b;
                }
            }
        }
        return b;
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

    PushPath.StagedMark stagedMark() {
        List<PushPath.StagedPush<?>> s = staged;
        List<PushPath.StagedBatch> b = batches;
        return new PushPath.StagedMark(s != null ? s.size() : 0, b != null ? b.size() : 0);
    }

    void truncateStaged(PushPath.StagedMark mark) {
        List<PushPath.StagedPush<?>> s = staged;
        if (s != null) {
            while (s.size() > mark.pushes()) {
                s.removeLast();
            }
        }
        List<PushPath.StagedBatch> b = batches;
        if (b != null) {
            while (b.size() > mark.batches()) {
                b.removeLast();
            }
        }
    }

    Map<String, String> systemMeta() {
        return row.systemMeta();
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
     * same thread must not open a second span, while concurrent {@code Pipeline.parallel} branches
     * on distinct virtual threads each open their own thread-local scope).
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
    public void reportProgress(int percent, @Nullable String message) {
        if (percent < 0 || percent > 100) {
            throw new IllegalArgumentException("Progress percent must be in [0, 100]: " + percent);
        }
        String clean = message != null && message.indexOf('\0') >= 0 ? message.replace("\0", "") : message;
        engine.pendingProgress.put(row.taskId(), new PostgresProtocol.ProgressUpdate(row.taskId(), row.claimToken(), percent, clean));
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
        Map<String, String> meta = engine.safeCaptureSystemMeta(draft.topic().name());
        writableStaged().add(new PushPath.StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
    }

    @Override
    public void pushBatch(BatchDraft batch) {
        Objects.requireNonNull(batch, "batch");
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        BatchDraft intercepted = engine.pushes.interceptBatch(batch, new PushInterceptor.PushContext(row.taskId(), root));
        Map<String, Map<String, String>> metaByTopic = new HashMap<>();
        for (TaskDraft<?> d : intercepted.children()) {
            metaByTopic.computeIfAbsent(d.topic().name(), engine::safeCaptureSystemMeta);
        }
        for (BatchDraft.Result r : VardeEngine.BATCH_SLOTS) {
            TaskDraft<?> cb = intercepted.callback(r);
            if (cb != null) {
                metaByTopic.computeIfAbsent(cb.topic().name(), engine::safeCaptureSystemMeta);
            }
        }
        writableBatches().add(new PushPath.StagedBatch(intercepted, row.taskId(), root, Map.copyOf(metaByTopic)));
    }

    @Override
    public <C> void pushAll(List<TaskDraft<C>> drafts) {
        Objects.requireNonNull(drafts, "drafts");
        if (drafts.isEmpty()) {
            return;
        }
        List<TaskDraft<C>> copy = List.copyOf(drafts);
        String firstTopic = copy.getFirst().topic().name();
        for (int i = 1; i < copy.size(); i++) {
            if (!copy.get(i).topic().name().equals(firstTopic)) {
                throw new IllegalArgumentException("pushAll requires all drafts to target the same topic");
            }
        }
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        List<TaskDraft<C>> intercepted = engine.pushes.interceptPush(copy, new PushInterceptor.PushContext(row.taskId(), root));
        Map<String, String> meta = engine.safeCaptureSystemMeta(firstTopic);
        writableStaged().add(new PushPath.StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
    }
}
