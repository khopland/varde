package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.Objects;
import java.util.Set;

import org.assertj.core.api.AbstractAssert;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Fluent AssertJ assertions over a {@link VardeWorkflows} runtime.
 */
@Experimental
public final class WorkflowAdminAssert extends AbstractAssert<WorkflowAdminAssert, VardeWorkflows> {

    WorkflowAdminAssert(@Nullable VardeWorkflows actual) {
        super(actual, WorkflowAdminAssert.class);
    }

    private WorkflowAdmin admin() {
        isNotNull();
        return Objects.requireNonNull(actual).admin();
    }

    public WorkflowAdminAssert hasNoStuckRuns() {
        return hasNoneInStatus(RunStatus.STUCK);
    }

    public WorkflowAdminAssert hasNoFailedRuns() {
        return hasNoneInStatus(RunStatus.FAILED);
    }

    public WorkflowAdminAssert hasNoCompensationFailures() {
        return hasNoneInStatus(RunStatus.COMPENSATION_FAILED);
    }

    public WorkflowAdminAssert hasRunCount(Class<? extends WorkflowSpec<?, ?>> workflow, RunStatus status, long expected) {
        Objects.requireNonNull(workflow, "workflow");
        Objects.requireNonNull(status, "status");
        String name = WorkflowDescriptor.nameOf(workflow);
        long actualCount = admin().countRuns(WorkflowAdmin.RunQuery.all().workflowName(name).statuses(Set.of(status)));
        if (actualCount != expected) {
            failWithMessage("Expected %d run(s) of workflow '%s' in status <%s>, but found %d",
                expected, name, status, actualCount);
        }
        return this;
    }

    private WorkflowAdminAssert hasNoneInStatus(RunStatus status) {
        List<WorkflowAdmin.RunInfo> runs = admin().runs(WorkflowAdmin.RunQuery.all().statuses(Set.of(status)).page(10, 0));
        if (!runs.isEmpty()) {
            List<String> summary = runs.stream()
                .map(r -> r.workflowName() + "/" + r.businessKey()
                    + (r.error() != null ? " (" + r.error().type() + ": " + r.error().message() + ")" : ""))
                .toList();
            failWithMessage("Expected no workflow runs in status <%s>, but found %d: %s",
                status, runs.size(), summary);
        }
        return this;
    }
}
