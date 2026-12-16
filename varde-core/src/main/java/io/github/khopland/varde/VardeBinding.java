package io.github.khopland.varde;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Handle to one or more mounted Varde topic handlers. Closing a binding unmounts its topic(s)
 * from the underlying {@link Varde} instance (draining in-flight work gracefully).
 *
 * <p>Bindings are idempotent to close and can be composed with {@link #of(VardeBinding...)} or
 * {@link #and(VardeBinding)} so a module or Spring {@code @Bean} method can return a single
 * lifecycle-managed {@code VardeBinding}.
 */
@FunctionalInterface
public interface VardeBinding extends AutoCloseable {

    /** Unmounts the bound topic handler(s). Calling {@code close()} more than once is a no-op. */
    @Override
    void close();

    /** Combines this binding with {@code other}; closing the returned binding closes {@code other} then {@code this}. */
    default VardeBinding and(VardeBinding other) {
        return of(this, Objects.requireNonNull(other, "other"));
    }

    /** Returns a no-op binding. */
    static VardeBinding empty() {
        return () -> {};
    }

    /**
     * Composes multiple bindings into a single {@link VardeBinding}. Closing the composite closes
     * each binding in reverse order, ensuring every binding is closed even if one throws.
     */
    static VardeBinding of(VardeBinding... bindings) {
        Objects.requireNonNull(bindings, "bindings");
        return of(List.of(bindings));
    }

    /**
     * Composes a collection of bindings into a single {@link VardeBinding}. Closing the composite
     * closes each binding in reverse order, ensuring every binding is closed even if one throws.
     */
    static VardeBinding of(Collection<? extends VardeBinding> bindings) {
        Objects.requireNonNull(bindings, "bindings");
        List<VardeBinding> copy = new ArrayList<>(bindings.size());
        for (VardeBinding binding : bindings) {
            copy.add(Objects.requireNonNull(binding, "binding"));
        }
        if (copy.isEmpty()) {
            return empty();
        }
        if (copy.size() == 1) {
            return copy.getFirst();
        }
        AtomicBoolean closed = new AtomicBoolean();
        return () -> {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            RuntimeException failure = null;
            for (int i = copy.size() - 1; i >= 0; i--) {
                try {
                    copy.get(i).close();
                } catch (RuntimeException e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure != null) {
                throw failure;
            }
        };
    }
}
