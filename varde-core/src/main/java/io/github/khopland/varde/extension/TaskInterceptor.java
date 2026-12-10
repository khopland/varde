package io.github.khopland.varde.extension;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * Execution around-interceptor for single-task ({@link io.github.khopland.varde.TaskHandler}) topics.
 *
 * <p>Runs on the task's virtual thread inside {@link io.github.khopland.varde.VardeObserver.Scope}
 * (so MDC and tracing spans are active) and before {@link io.github.khopland.varde.RetryPolicy}
 * classification. Interceptors may observe or transform the returned {@link Decision}, handle
 * thrown exceptions, short-circuit execution without calling {@link Invocation#proceed()}, or
 * register {@link Task#onCommit} hooks and staged follow-up pushes.
 */
@FunctionalInterface
public interface TaskInterceptor {

    Decision intercept(Task<?> task, Invocation next) throws Exception;

    @FunctionalInterface
    interface Invocation {
        Decision proceed() throws Exception;
    }
}
