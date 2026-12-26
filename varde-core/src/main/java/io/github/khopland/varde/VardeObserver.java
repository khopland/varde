package io.github.khopland.varde;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Observability hook for metrics, structured logging, and distributed trace propagation via
 * {@code system_meta} (never mutating user {@link Task#headers()}).
 */
public interface VardeObserver {

    VardeObserver NOOP = new VardeObserver() {};

    /**
     * Opens a scope around a push. {@link PushScope#systemMeta()} is context (e.g. W3C {@code traceparent} or MDC
     * values) to store in {@code run_queue.system_meta}. The scope stays open until the push completes, or fails with
     * {@link Scope#onError(Throwable)}.
     */
    default PushScope openPushScope(String topic) {
        return PushScope.NOOP;
    }

    /**
     * Opens a scoped execution context (e.g. trace span / MDC) on the virtual thread running a task.
     */
    default Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        return Scope.NOOP;
    }

    /**
     * Opens a scoped execution context around a {@link BatchHandler} call that handles more than one
     * task (a batch of one gets {@link #openExecutionScope} instead). {@code systemMetas.get(i)} is
     * the {@code system_meta} of {@code tasks.get(i)}.
     *
     * <p>The tasks may come from different producers, so there is no single parent trace. A batch
     * handler that works on one task at a time can open that task's own scope with
     * {@link Task#openScope()}.
     */
    default Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        return Scope.NOOP;
    }

    /**
     * Opens a scoped execution context around one named {@link Pipeline} step (for example a child
     * trace span, MDC {@code varde.step}, or per-step timer).
     */
    default Scope openStepScope(String topic, String stepName) {
        return Scope.NOOP;
    }

    /**
     * Opens a scope for work that has propagated headers ({@link Varde.Builder#propagateHeaders}) but no task that carries
     * them, such as a workflow run. An observer that shows some headers shows those in {@code headers}, and none of the
     * others. Those of a task are in {@link Task#headers()} in {@link #openExecutionScope}.
     */
    default Scope openHeaderScope(Map<String, String> headers) {
        return Scope.NOOP;
    }

    /**
     * What this observer has put on the current thread and other threads don't see, such as the span of the task, for
     * {@link TopicScope#capture()}. {@link ContextSnapshot#attach()} puts it on another thread without starting anything new.
     * The SLF4J MDC is captured already.
     */
    default ContextSnapshot captureContext() {
        return ContextSnapshot.NOOP;
    }

    /**
     * Receives every {@link TaskEvent}: what happened to a task, with its id, identifier, lineage, headers,
     * {@code system_meta}, durations and error.
     */
    default void onEvent(TaskEvent event) {}

    default void onHeartbeat(boolean alive, Duration duration) {}

    /**
     * This node lost its lease, for example because the database was out of reach for too long, and goes on as a new
     * node. The tasks that it was running run again, here or elsewhere.
     */
    default void onRejoin(long lostNodeId, long nodeId) {}

    default void onHousekeep(int promoted, int expiredTtl, int requeued) {}

    /** Observability context of one thread, to have on others as well. */
    @FunctionalInterface
    interface ContextSnapshot {
        ContextSnapshot NOOP = () -> Scope.NOOP;

        /** Puts the context on this thread until the scope closes. */
        Scope attach();
    }

    @FunctionalInterface
    interface Scope extends AutoCloseable {
        Scope NOOP = () -> {};

        /**
         * Records a failure that occurred while this scope was active, right before {@link #close()}.
         * Tracing observers (such as Micrometer Observation / OpenTelemetry) can mark the span as errored.
         */
        default void onError(Throwable error) {}

        @Override
        void close();
    }

    /**
     * Scoped push context returned by {@link #openPushScope(String)}: carries {@code system_meta}
     * captured at push start and stays open across the push's SQL/transaction lifecycle.
     */
    interface PushScope extends Scope {
        PushScope NOOP = Map::of;

        /** Engine-level metadata captured for {@code run_queue.system_meta}. */
        Map<String, String> systemMeta();

        /**
         * Releases any thread-local scope while leaving the underlying producer observation open
         * until {@link #close()} (used when a push joins an outer transaction or stages onto a task).
         */
        default void detachScope() {}

        @Override
        default void close() {}

        static PushScope of(Map<String, String> systemMeta) {
            if (systemMeta.isEmpty()) {
                return NOOP;
            }
            Map<String, String> copy = Map.copyOf(systemMeta);
            return () -> copy;
        }
    }

    /**
     * Returns an observer that captures the given SLF4J MDC keys at push time into
     * {@code system_meta} (never mutating user {@link Task#headers()}) and restores them on the
     * virtual thread running each task.
     */
    static VardeObserver mdc(Collection<String> keys) {
        return new MdcVardeObserver(keys);
    }

    /** Passes everything on to all {@code observers}. When one throws, the others still get their turn. */
    static VardeObserver composite(List<VardeObserver> observers) {
        return switch (observers.size()) {
            case 0 -> NOOP;
            case 1 -> observers.getFirst();
            default -> new CompositeObserver(List.copyOf(observers));
        };
    }
}
