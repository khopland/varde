package io.github.khopland.varde;

import java.time.Duration;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Observability hook for metrics, structured logging, and distributed trace propagation via
 * {@code system_meta} (never mutating user {@link Task#headers()}).
 */
public interface VardeObserver {

    VardeObserver NOOP = new VardeObserver() {};

    /**
     * Captures engine-level context (e.g. W3C {@code traceparent}) at push time to persist in
     * {@code run_queue.system_meta}.
     */
    default Map<String, String> captureSystemMeta(String topic) {
        return Map.of();
    }

    /**
     * Opens a scoped push context around a push operation, capturing engine-level context (e.g. W3C
     * {@code traceparent} or MDC headers) into {@link PushScope#systemMeta()} before SQL runs and
     * keeping any producer observation open until the push completes or fails via
     * {@link Scope#onError(Throwable)}.
     *
     * <p>The default implementation delegates to {@link #captureSystemMeta(String)} with a no-op close.
     */
    default PushScope openPushScope(String topic) {
        return PushScope.of(captureSystemMeta(topic));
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
     * Receives every task-level {@link TaskEvent}. The engine reports task activity only through
     * this method; the default implementation forwards each event to the matching per-topic
     * callback below ({@link #onPush}, {@link #onClaim}, {@link #onComplete}, ...), so observers
     * written against those callbacks keep working unchanged.
     *
     * <p>Override this to receive the full event (task id, identifier, lineage, headers,
     * {@code system_meta}, durations, error). An override that does not call
     * {@code VardeObserver.super.onEvent(event)} stops the per-topic callbacks from firing.
     *
     * <p>{@link TaskEvent.LostClaim} has no per-topic callback. {@link TaskEvent.Cancelled} maps to
     * {@link #onComplete}, as it always has.
     */
    default void onEvent(TaskEvent event) {
        switch (event) {
            case TaskEvent.Pushed p -> onPush(p.topic(), p.status());
            case TaskEvent.Claimed c -> onClaim(c.topic(), c.runs().size());
            case TaskEvent.Completed c -> onComplete(c.topic(), c.handlerDuration());
            case TaskEvent.Cancelled c -> onComplete(c.topic(), c.handlerDuration());
            case TaskEvent.Retried r -> onRetry(r.topic(), r.handlerDuration());
            case TaskEvent.DeadLettered d -> onDeadLetter(d.topic(), d.handlerDuration());
            case TaskEvent.Later l -> onLater(l.topic(), l.handlerDuration());
            case TaskEvent.Suspended s -> onSuspend(s.topic(), s.handlerDuration());
            case TaskEvent.Filtered f -> onFiltered(f.topic(), f.handlerDuration());
            case TaskEvent.LostClaim _ -> { }
        }
    }

    default void onPush(String topic, PushResult.Status status) {}

    default void onClaim(String topic, int count) {}

    default void onComplete(String topic, Duration handlerDuration) {}

    default void onRetry(String topic, Duration handlerDuration) {}

    default void onDeadLetter(String topic, Duration handlerDuration) {}

    default void onLater(String topic, Duration handlerDuration) {}

    default void onSuspend(String topic, Duration handlerDuration) {}

    /**
     * A handler decided {@link Decision#filtered}. Counts as a completion unless overridden, so
     * observers written before filtering existed keep their totals.
     */
    default void onFiltered(String topic, Duration handlerDuration) {
        onComplete(topic, handlerDuration);
    }

    default void onHeartbeat(boolean alive, Duration duration) {}

    default void onHousekeep(int promoted, int expiredTtl, int requeued) {}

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

    static VardeObserver composite(List<VardeObserver> observers) {
        List<VardeObserver> copy = List.copyOf(observers);
        if (copy.isEmpty()) {
            return NOOP;
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        return new VardeObserver() {
            @Override
            public Map<String, String> captureSystemMeta(String topic) {
                Map<String, String> merged = null;
                for (VardeObserver obs : copy) {
                    Map<String, String> m = obs.captureSystemMeta(topic);
                    if (!m.isEmpty()) {
                        if (merged == null) {
                            merged = new LinkedHashMap<>();
                        }
                        merged.putAll(m);
                    }
                }
                return merged != null ? merged : Map.of();
            }

            @Override
            public PushScope openPushScope(String topic) {
                PushScope[] scopes = new PushScope[copy.size()];
                Map<String, String> merged = null;
                int opened = 0;
                try {
                    for (int i = 0; i < copy.size(); i++) {
                        PushScope s = copy.get(i).openPushScope(topic);
                        scopes[i] = s;
                        opened++;
                        Map<String, String> m = s.systemMeta();
                        if (!m.isEmpty()) {
                            if (merged == null) {
                                merged = new LinkedHashMap<>();
                            }
                            merged.putAll(m);
                        }
                    }
                } catch (Throwable t) {
                    for (int j = opened - 1; j >= 0; j--) {
                        try {
                            scopes[j].close();
                        } catch (Throwable suppressed) {
                            t.addSuppressed(suppressed);
                        }
                    }
                    throw t;
                }
                Map<String, String> meta = merged != null ? Map.copyOf(merged) : Map.of();
                return new PushScope() {
                    @Override
                    public Map<String, String> systemMeta() {
                        return meta;
                    }

                    @Override
                    public void detachScope() {
                        for (int i = scopes.length - 1; i >= 0; i--) {
                            try {
                                scopes[i].detachScope();
                            } catch (RuntimeException ignored) {
                                // Best-effort detach
                            }
                        }
                    }

                    @Override
                    public void onError(Throwable error) {
                        for (int i = scopes.length - 1; i >= 0; i--) {
                            try {
                                scopes[i].onError(error);
                            } catch (RuntimeException ignored) {
                                // Best-effort error tagging
                            }
                        }
                    }

                    @Override
                    public void close() {
                        Throwable first = null;
                        for (int i = scopes.length - 1; i >= 0; i--) {
                            try {
                                scopes[i].close();
                            } catch (Throwable t) {
                                if (first == null) {
                                    first = t;
                                } else {
                                    first.addSuppressed(t);
                                }
                            }
                        }
                        if (first instanceof RuntimeException re) {
                            throw re;
                        }
                        if (first instanceof Error err) {
                            throw err;
                        }
                    }
                };
            }

            @Override
            public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
                return openAll(obs -> obs.openExecutionScope(task, systemMeta));
            }

            @Override
            public Scope openBatchExecutionScope(
                String topic,
                List<? extends Task<?>> tasks,
                List<Map<String, String>> systemMetas
            ) {
                return openAll(obs -> obs.openBatchExecutionScope(topic, tasks, systemMetas));
            }

            @Override
            public Scope openStepScope(String topic, String stepName) {
                return openAll(obs -> obs.openStepScope(topic, stepName));
            }

            private Scope openAll(Function<VardeObserver, Scope> opener) {
                Scope[] scopes = new Scope[copy.size()];
                int opened = 0;
                try {
                    for (int i = 0; i < copy.size(); i++) {
                        scopes[i] = opener.apply(copy.get(i));
                        opened++;
                    }
                } catch (Throwable t) {
                    for (int j = opened - 1; j >= 0; j--) {
                        try {
                            scopes[j].close();
                        } catch (Throwable suppressed) {
                            t.addSuppressed(suppressed);
                        }
                    }
                    throw t;
                }
                return new Scope() {
                    @Override
                    public void onError(Throwable error) {
                        for (int i = scopes.length - 1; i >= 0; i--) {
                            try {
                                scopes[i].onError(error);
                            } catch (RuntimeException ignored) {
                                // Best-effort error tagging; never mask the handler's exception
                            }
                        }
                    }

                    @Override
                    public void close() {
                        Throwable first = null;
                        for (int i = scopes.length - 1; i >= 0; i--) {
                            try {
                                scopes[i].close();
                            } catch (Throwable t) {
                                if (first == null) {
                                    first = t;
                                } else {
                                    first.addSuppressed(t);
                                }
                            }
                        }
                        if (first instanceof RuntimeException re) {
                            throw re;
                        }
                        if (first instanceof Error err) {
                            throw err;
                        }
                    }
                };
            }

            private void forEach(java.util.function.Consumer<VardeObserver> action) {
                RuntimeException first = null;
                for (VardeObserver obs : copy) {
                    try {
                        action.accept(obs);
                    } catch (RuntimeException e) {
                        if (first == null) {
                            first = e;
                        } else {
                            first.addSuppressed(e);
                        }
                    }
                }
                if (first != null) {
                    throw first;
                }
            }

            @Override
            public void onEvent(TaskEvent event) {
                forEach(obs -> obs.onEvent(event));
            }

            @Override
            public void onPush(String topic, PushResult.Status status) {
                forEach(obs -> obs.onPush(topic, status));
            }

            @Override
            public void onClaim(String topic, int count) {
                forEach(obs -> obs.onClaim(topic, count));
            }

            @Override
            public void onComplete(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onComplete(topic, handlerDuration));
            }

            @Override
            public void onRetry(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onRetry(topic, handlerDuration));
            }

            @Override
            public void onDeadLetter(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onDeadLetter(topic, handlerDuration));
            }

            @Override
            public void onLater(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onLater(topic, handlerDuration));
            }

            @Override
            public void onSuspend(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onSuspend(topic, handlerDuration));
            }

            @Override
            public void onFiltered(String topic, Duration handlerDuration) {
                forEach(obs -> obs.onFiltered(topic, handlerDuration));
            }

            @Override
            public void onHeartbeat(boolean alive, Duration duration) {
                forEach(obs -> obs.onHeartbeat(alive, duration));
            }

            @Override
            public void onHousekeep(int promoted, int expiredTtl, int requeued) {
                forEach(obs -> obs.onHousekeep(promoted, expiredTtl, requeued));
            }
        };
    }
}
