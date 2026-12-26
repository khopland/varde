package io.github.khopland.varde.quarkus.runtime;

import java.util.List;
import java.util.Map;

import io.github.khopland.varde.Decision;
import io.github.khopland.varde.Task;
import io.github.khopland.varde.TopicOptions;
import io.github.khopland.varde.extension.BatchInterceptor;
import io.github.khopland.varde.extension.TaskInterceptor;
import io.github.khopland.varde.extension.TopicExtension;

import io.quarkus.arc.Arc;
import io.quarkus.arc.InjectableContext.ContextState;
import io.quarkus.arc.ManagedContext;
import org.jspecify.annotations.Nullable;

/** Gives each run of a handler a CDI request context of its own, which among others an injected {@code EntityManager} needs. */
final class RequestScope implements TopicExtension {

    /** A context that is active on this thread until it is closed. */
    static final class Active implements AutoCloseable {
        private final ManagedContext context = Arc.container().requestContext();
        private final @Nullable ContextState before = context.getStateIfActive();

        Active() {
            context.activate(null);
        }

        @Override
        public void close() {
            try {
                context.terminate();
            } finally {
                if (before != null) {
                    context.activate(before);
                }
            }
        }
    }

    @Override
    public String name() {
        return "request-scope";
    }

    @Override
    public TaskInterceptor taskInterceptor(String topic, TopicOptions options) {
        return RequestScope::around;
    }

    @Override
    public BatchInterceptor batchInterceptor(String topic, TopicOptions options) {
        return RequestScope::around;
    }

    private static Decision around(Task<?> task, TaskInterceptor.Invocation next) throws Exception {
        try (Active _ = new Active()) {
            return next.proceed();
        }
    }

    private static Map<Long, Decision> around(List<? extends Task<?>> batch, BatchInterceptor.Invocation next) throws Exception {
        try (Active _ = new Active()) {
            return next.proceed();
        }
    }
}
