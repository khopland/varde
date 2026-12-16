package io.github.khopland.varde.flow;

import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.TypeRef;

/**
 * Handle to a child workflow run started from a parent {@link Flow}.
 *
 * @param <O> child workflow output type
 */
public final class ChildHandle<O> {

    private final UUID runId;
    private final WorkflowRef<?, O> workflowRef;
    private final String businessKey;

    ChildHandle(UUID runId, WorkflowRef<?, O> workflowRef, String businessKey) {
        this.runId = Objects.requireNonNull(runId, "runId");
        this.workflowRef = Objects.requireNonNull(workflowRef, "workflowRef");
        this.businessKey = Objects.requireNonNull(businessKey, "businessKey");
    }

    public UUID runId() {
        return runId;
    }

    public String workflowName() {
        return workflowRef.name();
    }

    public String businessKey() {
        return businessKey;
    }

    public TypeRef<O> outputType() {
        return workflowRef.outputType();
    }

    WorkflowRef<?, O> workflowRef() {
        return workflowRef;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof ChildHandle<?> other && runId.equals(other.runId);
    }

    @Override
    public int hashCode() {
        return runId.hashCode();
    }

    @Override
    public String toString() {
        return "ChildHandle[" + workflowRef.name() + "/" + runId + "]";
    }
}
