package io.github.khopland.varde.extension;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * Execution around-interceptor for batch ({@link io.github.khopland.varde.BatchHandler}) topics.
 *
 * <p>Runs on the batch worker thread before {@link io.github.khopland.varde.RetryPolicy}
 * classification. Interceptors may observe or transform per-task {@link Decision} entries, pass a
 * decorated batch (such as tasks wrapped in {@link io.github.khopland.varde.ForwardingTask}) to
 * {@link Invocation#proceed(List)}, handle thrown exceptions, or short-circuit execution without
 * calling {@link Invocation#proceed()}.
 */
@FunctionalInterface
public interface BatchInterceptor {

    Map<Long, Decision> intercept(List<? extends Task<?>> batch, Invocation next) throws Exception;

    @FunctionalInterface
    interface Invocation {

        /** Proceeds to the next interceptor or handler with the current batch. */
        Map<Long, Decision> proceed() throws Exception;

        /**
         * Proceeds to the next interceptor or handler with {@code batch} (for example tasks wrapped
         * in {@link io.github.khopland.varde.ForwardingTask} decorators).
         *
         * <p>The replacement must have the same size and preserve each task's identity
         * ({@link Task#id()} and {@link Task#topic()}) in the same order.
         */
        default Map<Long, Decision> proceed(List<? extends Task<?>> batch) throws Exception {
            throw new UnsupportedOperationException("proceed(List) is not supported by this Invocation");
        }
    }
}
