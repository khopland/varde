package io.github.khopland.varde.engine;

import io.github.khopland.varde.BatchHandler;
import io.github.khopland.varde.Decision;
import io.github.khopland.varde.PayloadCodec;
import io.github.khopland.varde.TaskEvent;
import io.github.khopland.varde.TaskHandler;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.TopicScope;
import io.github.khopland.varde.UnreadablePayloadException;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.VardeObserver;
import io.github.khopland.varde.extension.ClaimContextRegistration;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadFactory;
import org.jspecify.annotations.Nullable;

/**
 * Decodes payloads, runs {@link TaskHandler} or {@link BatchHandler}, manages claim contexts, and classifies failures
 * and unreadable payloads for one {@link TopicWorker}.
 */
final class TaskRunner<T> {

    /** How long after its push a task that this node cannot read may still be from a deploy that rolls out. */
    static final Duration UNREADABLE_WAIT = Duration.ofHours(1);

    private static final String FORCED_STOP = "This node stopped before the handler was done";

    /** Receives the final decision for one or more tasks once execution finishes. */
    @FunctionalInterface
    interface Finisher<T> {
        void finish(List<ActiveTaskHandle<T>> tasks, Decision decision);
    }

    private final VardeEngine engine;
    private final String topic;
    private final TopicOptions options;
    private final @Nullable TaskHandler<T> handler;
    private final @Nullable BatchHandler<T> batchHandler;
    private final PayloadCodec<T> codec;
    private final List<ClaimContextRegistration<?>> contexts;
    private final ThreadFactory taskThreads;

    TaskRunner(
        VardeEngine engine, String topic, TopicOptions options, @Nullable TaskHandler<T> handler,
        @Nullable BatchHandler<T> batchHandler, PayloadCodec<T> codec, List<ClaimContextRegistration<?>> contexts
    ) {
        this.engine = engine;
        this.topic = topic;
        this.options = options;
        this.handler = handler;
        this.batchHandler = batchHandler;
        this.codec = codec;
        this.contexts = contexts;
        this.taskThreads = Thread.ofVirtual().name("varde-" + topic + "-task-", 0).factory();
    }

    boolean takesBatches() {
        return batchHandler != null;
    }

    TaskEvent.@Nullable Run runEvent(ClaimedRow row, Instant claimedAt) {
        return engine.eventsEnabled ? TaskEvent.Run.builder(topic, row.taskId(), row.identifier(), row.createdAt(), claimedAt)
            .claimToken(row.claimToken()).failures(row.failures()).parentId(row.parentId()).rootId(row.rootId())
            .headers(row.headers()).systemMeta(EngineSupport.visible(row.systemMeta())).build()
            : null;
    }

    Decision classify(Decision decision) {
        return decision instanceof Decision.Retry r && r.counted() && r.retryAfter() == null ? classify(r.cause())
            : Signals.check(decision, topic, options);
    }

    private Decision classify(Throwable cause) {
        return switch (options.retryPolicy().classify(cause)) {
            case DEAD_LETTER -> Decision.deadLetter(cause);
            case NOT_COUNTED -> Decision.retryUncounted(cause);
            case COUNTED -> Decision.retry(cause);
        };
    }

    /** What a failure makes of a task, unless this node interrupted it to stop: then it runs again as if it never had. */
    private Decision classifyUnlessStopped(Throwable cause) {
        return engine.lifecycle.forcedStop ? Decision.retryUncounted(Duration.ZERO, new VardeException(FORCED_STOP, cause)) : classify(cause);
    }

    /** What a handler returned, where a retry may be its way to pass on the interrupt of a forced stop. */
    private Decision returned(@Nullable ActiveTaskHandle<T> task, BatchDeadline deadline, Decision decision) {
        if (!engine.lifecycle.forcedStop || !(decision instanceof Decision.Retry r) || !r.counted()) {
            return decision;
        }
        return r.retryAfter() != null ? Decision.retryUncounted(r.retryAfter(), r.cause()) : failure(task, deadline, r.cause());
    }

    /** What an exception makes of a task. An interrupt counts as the cancel request, deadline or stop that caused it. */
    Decision failure(@Nullable ActiveTaskHandle<T> task, BatchDeadline deadline, Throwable t) {
        if (t instanceof InterruptedException || Thread.currentThread().isInterrupted()) {
            if (task != null && task.isCancelRequested()) {
                return Decision.cancelled();
            }
            if (deadline.isPassed()) {
                return classify(deadline.exceeded(t));
            }
        }
        return classifyUnlessStopped(t);
    }

    boolean decode(ActiveTaskHandle<T> task, ClaimedRow row, Finisher<T> finisher) {
        Throwable injected = engine.testHooks.injectedFailure(topic);
        if (injected != null) {
            finisher.finish(List.of(task), Decision.retry(injected));
            return false;
        }
        Duration later = engine.testHooks.postponed(task);
        if (later != null) {
            finisher.finish(List.of(task), Decision.later(later));
            return false;
        }
        try {
            task.payload = row.payload() != null ? codec.decode(row.payload(), row.contentType()) : null;
            return true;
        } catch (Throwable t) {
            finisher.finish(List.of(task), unreadable(row, t));
            return false;
        }
    }

    /** A newer version of the application may have pushed it, so a young task waits for a node that can read it. */
    private Decision unreadable(ClaimedRow row, Throwable t) {
        if (EngineSupport.isFatalError(t)) {
            return Decision.retryUncounted(t);
        }
        Duration age = Duration.between(row.createdAt(), engine.now());
        var reg = engine.topics.get(topic);
        String targetType = reg != null ? reg.payloadType().toString() : "(unknown)";
        String storedContentType = row.contentType() != null ? row.contentType() : "(none)";
        Decision decision = classify(new UnreadablePayloadException(
            EngineDiagnostics.unreadablePayload(topic, row.taskId(), age, storedContentType,
                codec.contentType(), codec.getClass().getSimpleName(), targetType, t), t));
        if (decision instanceof Decision.Retry retry && retry.counted() && age.compareTo(UNREADABLE_WAIT) < 0) {
            // As long as it has waited, up to a minute
            return Decision.retryUncounted(Duration.ofMillis(Math.clamp(age.toMillis(), 1_000L, 60_000L)), retry.cause());
        }
        return decision;
    }

    boolean openContexts(
        TaskContexts<T> opened, List<ActiveTaskHandle<T>> tasks, BatchDeadline deadline, Finisher<T> finisher
    ) {
        Thread current = Thread.currentThread();
        tasks.forEach(task -> task.attach(current, false));
        try {
            opened.open(contexts);
            return true;
        } catch (Throwable t) {
            finisher.finish(tasks, failure(null, deadline, t));
            return false;
        } finally {
            tasks.forEach(ActiveTaskHandle::detach);
        }
    }

    void applyContexts(TaskContexts<T> open, List<ActiveTaskHandle<T>> done) {
        BatchDeadline deadline = done.getFirst().deadline;
        Thread current = Thread.currentThread();
        done.forEach(task -> task.attach(current, false));
        try {
            Committer.<@Nullable Void, Exception>committing(() -> {
                open.apply(override -> classify(returned(null, deadline, override)));
                return null;
            });
            for (ActiveTaskHandle<T> task : done) {
                Decision decision = Objects.requireNonNull(task.decision);
                Decision checked = Signals.checkRead(task, decision);
                if (!checked.equals(decision)) {
                    task.decision = classify(checked);
                }
            }
        } catch (Throwable t) {
            Decision failure = failure(null, deadline, t);
            done.forEach(task -> task.decision = Decision.merge(Objects.requireNonNull(task.decision), failure));
        } finally {
            done.forEach(ActiveTaskHandle::detach);
            clearInterrupt();
        }
    }

    /** Runs decoded tasks on this thread (for batches or batchSize == 1) or on virtual threads. */
    void dispatch(List<ActiveTaskHandle<T>> runnable, int batchSize, BatchDeadline deadline, Finisher<T> finisher) {
        if (batchHandler != null) {
            runBatch(batchHandler, runnable, deadline, finisher);
        } else if (batchSize == 1 && runnable.size() == 1) { // or else a higher limit would have to wait for this handler
            run(runnable.getFirst(), finisher, false);
        } else {
            for (ActiveTaskHandle<T> task : runnable) {
                taskThreads.newThread(() -> run(task, finisher, true)).start();
            }
            return;
        }
        clearInterrupt();
    }

    /** An interrupt meant for a handler must not reach the commit that follows on this thread. */
    private void clearInterrupt() {
        if (!engine.closed) {
            var _ = Thread.interrupted();
        }
    }

    private void run(ActiveTaskHandle<T> task, Finisher<T> finisher, boolean separateThread) {
        long start = System.nanoTime();
        task.attach(Thread.currentThread(), true, separateThread);
        VardeObserver.Scope scope = task.openScope();
        Decision decision;
        try {
            decision = TopicScope.call(engine, task, () ->
                Objects.requireNonNull(Objects.requireNonNull(handler).handle(task), "handler returned null Decision"));
            decision = returned(task, task.deadline, decision);
            Throwable cause = decision instanceof Decision.Retry r ? r.cause()
                : decision instanceof Decision.DeadLetter d ? d.cause() : null;
            if (cause != null) {
                engine.observe(() -> scope.onError(cause));
            }
        } catch (Throwable t) {
            engine.observe(() -> scope.onError(t));
            decision = failure(task, task.deadline, t);
        }
        engine.observe(scope::close);
        task.detach();
        task.durationNanos = System.nanoTime() - start;
        finisher.finish(List.of(task), decision);
    }

    private void runBatch(
        BatchHandler<T> batch, List<ActiveTaskHandle<T>> tasks, BatchDeadline deadline, Finisher<T> finisher
    ) {
        long start = System.nanoTime();
        Thread current = Thread.currentThread();
        tasks.forEach(task -> task.attach(current, tasks.size() == 1));
        VardeObserver.Scope scope = openBatchScope(tasks);
        Map<Long, Decision> decisions = Map.of();
        Throwable error = null;
        try {
            decisions = Objects.requireNonNull(TopicScope.callWithOwner(engine,
                () -> batch.handle(Collections.unmodifiableList(tasks))), "handler returned no decisions");
            requireOwnTasks(decisions, tasks);
        } catch (Throwable t) {
            engine.observe(() -> scope.onError(t));
            error = t;
        }
        engine.observe(scope::close);
        long duration = System.nanoTime() - start;
        for (ActiveTaskHandle<T> task : tasks) {
            Decision decision = decisions.get(task.id());
            Throwable cause = error != null ? error : decision instanceof Decision.Retry r
                && r.cause() instanceof InterruptedException && (task.isCancelRequested() || deadline.isPassed()) ? r.cause() : null;
            task.durationNanos = duration;
            finisher.finish(List.of(task), cause != null ? failure(task, deadline, cause)
                : decision != null ? returned(task, deadline, decision) : Decision.success());
        }
        tasks.forEach(ActiveTaskHandle::detach);
    }

    /** A decision under a wrong id would otherwise go unseen, and the task that it was meant for would succeed. */
    private static void requireOwnTasks(Map<Long, Decision> decisions, List<? extends ActiveTaskHandle<?>> tasks) {
        Set<Long> unknown = new LinkedHashSet<>(decisions.keySet());
        tasks.forEach(task -> unknown.remove(task.id()));
        if (!unknown.isEmpty()) {
            throw new IllegalStateException("handler returned decisions for tasks that are not in the batch: " + unknown);
        }
    }

    private VardeObserver.Scope openBatchScope(List<ActiveTaskHandle<T>> tasks) {
        if (tasks.size() == 1) {
            return tasks.getFirst().openScope();
        }
        return !engine.eventsEnabled ? VardeObserver.Scope.NOOP : engine.observed(VardeObserver.Scope.NOOP,
            () -> engine.config.observer().openBatchExecutionScope(
                topic, List.copyOf(tasks), tasks.stream().map(ActiveTaskHandle::systemMeta).toList()));
    }
}
