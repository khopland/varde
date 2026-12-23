package io.github.khopland.varde.workflow;

import java.util.List;

import org.jetbrains.annotations.ApiStatus.Experimental;

/** Several handlers as one bean, like {@code TopicHandlers}. */
@Experimental
public record WorkflowHandlers(List<WorkflowHandler<?, ?>> handlers) {

    public static WorkflowHandlers of(WorkflowHandler<?, ?>... handlers) {
        return new WorkflowHandlers(List.of(handlers));
    }
}
