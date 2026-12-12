package io.github.khopland.varde.engine;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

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
    private final AtomicBoolean scopeOpen = new AtomicBoolean();
    final AtomicReference<@Nullable Thread> runningThread = new AtomicReference<>();
    final List<CommitHook> hooks = new CopyOnWriteArrayList<>();
    final List<PushPath.StagedPush<?>> staged = new CopyOnWriteArrayList<>();
    final List<PushPath.StagedBatch> batches = new CopyOnWriteArrayList<>();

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
        runningThread.set(thread);
        if ((cancelRequested.get() && interruptOnCancel) || batchDeadline.isPassed()) {
            thread.interrupt();
        }
    }

    void detachThread() {
        runningThread.set(null);
    }

    void markCancelRequested() {
        cancelRequested.set(true);
        if (interruptOnCancel) {
            Thread t = runningThread.get();
            if (t != null) {
                t.interrupt();
            }
        }
    }

    void interruptForDeadline() {
        Thread t = runningThread.get();
        if (t != null) {
            t.interrupt();
        }
    }

    List<CommitHook> commitHooks() {
        return hooks;
    }

    List<PushPath.StagedPush<?>> stagedPushes() {
        return staged;
    }

    List<PushPath.StagedBatch> stagedBatches() {
        return batches;
    }

    PushPath.StagedMark stagedMark() {
        return new PushPath.StagedMark(staged.size(), batches.size());
    }

    void truncateStaged(PushPath.StagedMark mark) {
        while (staged.size() > mark.pushes()) {
            staged.removeLast();
        }
        while (batches.size() > mark.batches()) {
            batches.removeLast();
        }
    }

    Map<String, String> systemMeta() {
        return row.systemMeta();
    }

    /**
     * Opens this task's observer scope unless it is already open (the engine opens it around a
     * single-task handler and a batch of one, so a {@code Pipeline} step inside must not open a
     * second span for the same task).
     */
    @Override
    public VardeObserver.Scope openScope() {
        if (!scopeOpen.compareAndSet(false, true)) {
            return VardeObserver.Scope.NOOP;
        }
        VardeObserver.Scope scope;
        try {
            scope = engine.safeOpenScope(this);
        } catch (Throwable t) {
            scopeOpen.set(false);
            throw t;
        }
        return () -> {
            try {
                scope.close();
            } finally {
                scopeOpen.set(false);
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
        hooks.add(Objects.requireNonNull(hook, "hook"));
    }

    @Override
    public <C> void push(TaskDraft<C> draft) {
        Objects.requireNonNull(draft, "draft");
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        List<TaskDraft<C>> intercepted = engine.pushes.interceptPush(List.of(draft), new PushInterceptor.PushContext(row.taskId(), root));
        Map<String, String> meta = engine.safeCaptureSystemMeta(draft.topic().name());
        staged.add(new PushPath.StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
    }

    @Override
    public void pushBatch(BatchDraft batch) {
        Objects.requireNonNull(batch, "batch");
        long root = row.rootId() != null ? row.rootId() : row.taskId();
        Map<String, Map<String, String>> metaByTopic = new HashMap<>();
        for (TaskDraft<?> d : batch.children()) {
            metaByTopic.computeIfAbsent(d.topic().name(), engine::safeCaptureSystemMeta);
        }
        for (BatchDraft.Result r : VardeEngine.BATCH_SLOTS) {
            TaskDraft<?> cb = batch.callback(r);
            if (cb != null) {
                metaByTopic.computeIfAbsent(cb.topic().name(), engine::safeCaptureSystemMeta);
            }
        }
        batches.add(new PushPath.StagedBatch(batch, row.taskId(), root, Map.copyOf(metaByTopic)));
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
        staged.add(new PushPath.StagedPush<>(List.copyOf(intercepted), row.taskId(), root, meta));
    }
}
