package io.github.khopland.varde.extension;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;

/**
 * Execution around-interceptor for single-task ({@link io.github.khopland.varde.TaskHandler}) topics.
 *
 * <p>Runs on the task's virtual thread inside {@link io.github.khopland.varde.VardeObserver.Scope}
 * (so MDC and tracing spans are active) and before {@link io.github.khopland.varde.RetryPolicy}
 * classification. Interceptors may observe or transform the returned {@link Decision}, pass a
 * decorated {@link Task} (such as a {@link io.github.khopland.varde.ForwardingTask}) to
 * {@link Invocation#proceed(Task)}, handle thrown exceptions, short-circuit execution without
 * calling {@link Invocation#proceed()}, or register {@link Task#onCommit} hooks and staged
 * follow-up pushes.
 */
@FunctionalInterface
public interface TaskInterceptor {

    Decision intercept(Task<?> task, Invocation next) throws Exception;

    @FunctionalInterface
    interface Invocation {

        /** Proceeds to the next interceptor or handler with the current task. */
        Decision proceed() throws Exception;

        /**
         * Proceeds to the next interceptor or handler with {@code task} (for example a
         * {@link io.github.khopland.varde.ForwardingTask} decorator).
         *
         * <p>The replacement must preserve the task's identity ({@link Task#id()} and
         * {@link Task#topic()}).
         */
        default Decision proceed(Task<?> task) throws Exception {
            throw new UnsupportedOperationException("proceed(Task) is not supported by this Invocation");
        }
    }
}
