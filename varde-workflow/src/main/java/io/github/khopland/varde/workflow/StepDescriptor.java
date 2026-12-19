package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Static description of a step in a compiled {@link Workflow}, exposed via {@link WorkflowAdmin#stepGraph(String)}
 * for introspection and UI DAG rendering.
 */
public record StepDescriptor(
    String path,
    String name,
    String kind,
    boolean batch,
    @Nullable String compensationName,
    List<StepDescriptor> children
) {
    public StepDescriptor {
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(kind, "kind");
        children = List.copyOf(Objects.requireNonNull(children, "children"));
    }
}
