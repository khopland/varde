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
    private final WorkflowDescriptor<?, O> descriptor;
    private final String businessKey;

    ChildHandle(UUID runId, WorkflowDescriptor<?, O> descriptor, String businessKey) {
        this.runId = Objects.requireNonNull(runId, "runId");
        this.descriptor = Objects.requireNonNull(descriptor, "descriptor");
        this.businessKey = Objects.requireNonNull(businessKey, "businessKey");
    }

    public UUID runId() {
        return runId;
    }

    public String workflowName() {
        return descriptor.name();
    }

    public String businessKey() {
        return businessKey;
    }

    public TypeRef<O> outputType() {
        return descriptor.outputType();
    }

    WorkflowDescriptor<?, O> descriptor() {
        return descriptor;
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
        return "ChildHandle[" + descriptor.name() + "/" + runId + "]";
    }
}
