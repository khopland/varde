package io.github.khopland.varde.workflow;

import java.util.List;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** A step of a workflow, as {@link WorkflowAdmin#stepGraph} and the dashboard show it. */
@Experimental
public record StepDescriptor(
    String path, String name, String kind, boolean batch, @Nullable String compensationName, List<StepDescriptor> children
) {
    public StepDescriptor {
        children = List.copyOf(children);
    }
}
