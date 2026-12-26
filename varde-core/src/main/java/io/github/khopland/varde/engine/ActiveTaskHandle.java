package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchSummary;
import io.github.khopland.varde.CommitHook;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.PushInterceptor.PushContext;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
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
    /** What the attempt came to; null while it runs. */
    volatile @Nullable Decision decision;
    volatile long durationNanos;
    private volatile @Nullable String step;
    private volatile boolean cancelRequested;
    /** This node has claimed another task with the same id, so a failover has lost this one or its claim. */
    volatile boolean replaced;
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

    /** Closes the scopes of the staged pushes, once. */
    void closeStaged(@Nullable Throwable error) {
        List<Staged> open;
        synchronized (this) {
            open = List.copyOf(staged);
            staged.clear();
        }
        open.forEach(s -> engine.pushes.close(s.scope, error));
    }

    @Nullable String step() {
        return step;
    }

    Map<String, String> systemMeta() {
        return row.systemMeta();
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
            () -> engine.config.observer().openExecutionScope(this, row.systemMeta()));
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
    public synchronized void onCommit(CommitHook hook) {
        hooks.add(Objects.requireNonNull(hook, "hook"));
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
        List<TaskDraft<C>> intercepted = engine.pushes.intercept(List.copyOf(drafts), origin);
        VardeObserver.PushScope scope = engine.pushes.openScope(intercepted.getFirst().topicName());
        scope.detachScope();
        try {
            PushPath.Prepared push = engine.pushes.prepare(intercepted, origin, row.batchId(), scope.systemMeta());
            synchronized (this) {
                staged.add(new Staged(push, scope));
            }
        } catch (Throwable t) {
            engine.pushes.close(scope, t);
            throw t;
        }
    }
}
