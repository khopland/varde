package io.github.khopland.varde;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

/** Passes everything on to several observers. When one throws, the others still get their turn. */
record CompositeObserver(List<VardeObserver> observers) implements VardeObserver {

    @Override
    public PushScope openPushScope(String topic) {
        List<PushScope> scopes = open(observer -> observer.openPushScope(topic));
        Map<String, String> meta = new LinkedHashMap<>();
        scopes.reversed().forEach(scope -> meta.putAll(scope.systemMeta()));
        return new Scopes(scopes, Map.copyOf(meta));
    }

    @Override
    public Scope openExecutionScope(Task<?> task, Map<String, String> systemMeta) {
        return new Scopes(open(observer -> observer.openExecutionScope(task, systemMeta)), Map.of());
    }

    @Override
    public Scope openBatchExecutionScope(String topic, List<? extends Task<?>> tasks, List<Map<String, String>> systemMetas) {
        return new Scopes(open(observer -> observer.openBatchExecutionScope(topic, tasks, systemMetas)), Map.of());
    }

    @Override
    public Scope openStepScope(String topic, String stepName) {
        return new Scopes(open(observer -> observer.openStepScope(topic, stepName)), Map.of());
    }

    @Override
    public Scope openHeaderScope(Map<String, String> headers) {
        return new Scopes(open(observer -> observer.openHeaderScope(headers)), Map.of());
    }

    @Override
    public ContextSnapshot captureContext() {
        List<ContextSnapshot> snapshots = observers.stream().map(VardeObserver::captureContext)
            .filter(snapshot -> !snapshot.equals(ContextSnapshot.NOOP)).toList();
        return snapshots.isEmpty() ? ContextSnapshot.NOOP
            : () -> new Scopes(open(snapshots, ContextSnapshot::attach), Map.of());
    }

    @Override
    public void onEvent(TaskEvent event) {
        rethrow(each(observers, observer -> observer.onEvent(event)));
    }

    @Override
    public void onHeartbeat(boolean alive, Duration duration) {
        rethrow(each(observers, observer -> observer.onHeartbeat(alive, duration)));
    }

    @Override
    public void onRejoin(long lostNodeId, long nodeId) {
        rethrow(each(observers, observer -> observer.onRejoin(lostNodeId, nodeId)));
    }

    @Override
    public void onHousekeep(int promoted, int expiredTtl, int requeued) {
        rethrow(each(observers, observer -> observer.onHousekeep(promoted, expiredTtl, requeued)));
    }

    /** Opens a scope per observer, and returns the last one first, because that is how they close. */
    private <S extends Scope> List<S> open(Function<VardeObserver, S> opener) {
        return open(observers, opener);
    }

    private static <A, S extends Scope> List<S> open(List<A> openers, Function<A, S> opener) {
        List<S> scopes = new ArrayList<>(openers.size());
        try {
            openers.forEach(each -> scopes.addFirst(opener.apply(each)));
        } catch (Throwable t) {
            Throwable closing = each(scopes, Scope::close);
            if (closing != null) {
                t.addSuppressed(closing);
            }
            throw t;
        }
        return scopes;
    }

    private record Scopes(List<? extends Scope> scopes, Map<String, String> systemMeta) implements PushScope {
        @Override
        public void detachScope() {
            each(scopes, scope -> {
                if (scope instanceof PushScope push) {
                    push.detachScope();
                }
            });
        }

        @Override
        public void onError(Throwable error) {
            each(scopes, scope -> scope.onError(error));
        }

        @Override
        public void close() {
            rethrow(each(scopes, Scope::close));
        }
    }

    /** Returns the first failure, with the others suppressed. */
    private static <A> @Nullable Throwable each(List<A> items, Consumer<? super A> action) {
        Throwable first = null;
        for (A item : items) {
            try {
                action.accept(item);
            } catch (Throwable t) {
                if (first == null) {
                    first = t;
                } else {
                    first.addSuppressed(t);
                }
            }
        }
        return first;
    }

    private static void rethrow(@Nullable Throwable failure) {
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        if (failure instanceof Error e) {
            throw e;
        }
    }
}
