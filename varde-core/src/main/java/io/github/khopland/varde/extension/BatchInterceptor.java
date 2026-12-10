package io.github.khopland.varde.extension;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * Execution around-interceptor for batch ({@link io.github.khopland.varde.BatchHandler} /
 * {@link io.github.khopland.varde.steps.Pipeline}) topics.
 *
 * <p>Runs on the batch worker thread before {@link io.github.khopland.varde.RetryPolicy}
 * classification. Interceptors may observe or transform per-task {@link Decision} entries,
 * handle thrown exceptions, or short-circuit execution without calling {@link Invocation#proceed()}.
 */
@FunctionalInterface
public interface BatchInterceptor {

    Map<Long, Decision> intercept(List<? extends Task<?>> batch, Invocation next) throws Exception;

    @FunctionalInterface
    interface Invocation {
        Map<Long, Decision> proceed() throws Exception;
    }
}
