package io.github.khopland.varde.workflow;

import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * Groups multiple {@link WorkflowHandler}s into one Spring {@code @Bean} or
 * {@link VardeWorkflows.Builder#handlers(WorkflowHandlers)} registration, mirroring {@code TopicHandlers}.
 */
public final class WorkflowHandlers {

    private final List<WorkflowHandler<?, ?>> handlers;

    private WorkflowHandlers(List<WorkflowHandler<?, ?>> handlers) {
        this.handlers = handlers;
    }

    public static WorkflowHandlers of(WorkflowHandler<?, ?>... handlers) {
        Objects.requireNonNull(handlers, "handlers");
        for (WorkflowHandler<?, ?> h : handlers) {
            Objects.requireNonNull(h, "handler");
        }
        return new WorkflowHandlers(List.of(handlers));
    }

    public static WorkflowHandlers of(Collection<? extends WorkflowHandler<?, ?>> handlers) {
        Objects.requireNonNull(handlers, "handlers");
        for (WorkflowHandler<?, ?> h : handlers) {
            Objects.requireNonNull(h, "handler");
        }
        return new WorkflowHandlers(List.copyOf(handlers));
    }

    public List<WorkflowHandler<?, ?>> handlers() {
        return handlers;
    }
}
