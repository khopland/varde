package io.github.khopland.varde.workflow;

import java.util.List;

/** Several handlers as one bean, like {@code TopicHandlers}. */
public record WorkflowHandlers(List<WorkflowHandler<?, ?>> handlers) {

    public static WorkflowHandlers of(WorkflowHandler<?, ?>... handlers) {
        return new WorkflowHandlers(List.of(handlers));
    }
}
