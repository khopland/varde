package io.github.khopland.varde.workflow;

import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.TypeRef;

/** Reference to a child workflow run started from a parent workflow step. */
public record ChildHandle<O>(UUID id, String workflowName, String businessKey, TypeRef<O> outputType) {
    public ChildHandle {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(workflowName, "workflowName");
        Objects.requireNonNull(businessKey, "businessKey");
        Objects.requireNonNull(outputType, "outputType");
    }
}
