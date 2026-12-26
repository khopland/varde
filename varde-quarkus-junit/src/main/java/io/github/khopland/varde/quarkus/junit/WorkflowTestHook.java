package io.github.khopland.varde.quarkus.junit;

import java.util.List;

import io.github.khopland.varde.junit.VardeTester;
import io.github.khopland.varde.workflow.VardeWorkflows;
import io.github.khopland.varde.workflow.WorkflowTester;

import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import org.jetbrains.annotations.ApiStatus.Internal;

/** Makes the {@link WorkflowTester}, and deletes the runs when Varde is reset. */
@Internal
@Singleton
public final class WorkflowTestHook implements TestHook {
    @Override
    public List<String> tablesToWipe() {
        return List.of("workflow_run");
    }

    @Produces
    @Singleton
    static WorkflowTester tester(VardeWorkflows workflows, VardeTester tester) {
        return WorkflowTester.of(workflows, tester);
    }
}
