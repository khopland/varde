package io.github.khopland.varde.flow;

/**
 * Throwing functional interfaces used across {@link Checkpoints} and {@link Flow}
 * so user lambdas can throw checked exceptions (e.g. {@code IOException}, {@code SQLException})
 * without boilerplate try/catch wrappers.
 */
public final class FlowFn {

    private FlowFn() {}

    @FunctionalInterface
    public interface ThrowingSupplier<T> {
        T get() throws Exception;
    }

    @FunctionalInterface
    public interface ThrowingRunnable {
        void run() throws Exception;
    }

    @FunctionalInterface
    public interface ThrowingFunction<T, R> {
        R apply(T input) throws Exception;
    }

    @FunctionalInterface
    public interface ThrowingConsumer<T> {
        void accept(T input) throws Exception;
    }

    @FunctionalInterface
    public interface ThrowingBiFunction<A, B, R> {
        R apply(A first, B second) throws Exception;
    }
}
