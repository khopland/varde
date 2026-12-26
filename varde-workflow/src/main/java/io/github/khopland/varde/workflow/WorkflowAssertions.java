package io.github.khopland.varde.workflow;

import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/**
 * Entry point for fluent AssertJ assertions on Varde workflow runs, outcomes, and admin state.
 *
 * <pre>{@code
 * import static io.github.khopland.varde.workflow.WorkflowAssertions.assertThat;
 *
 * assertThat(run)
 *     .failedWith(IllegalStateException.class, "no ship")
 *     .executedSteps("book", "left")
 *     .compensated("unleft", "unbook");
 * }</pre>
 *
 * <p>Requires {@code org.assertj:assertj-core} on the test classpath.
 */
@Experimental
public final class WorkflowAssertions {

    private WorkflowAssertions() {}

    /** Creates a fluent assertion for a persisted workflow {@link RunHandle}. */
    public static <O> WorkflowRunAssert<O> assertThat(@Nullable RunHandle<O> run) {
        return new WorkflowRunAssert<>(run);
    }

    /** Creates a fluent assertion for a terminal {@link RunOutcome}. */
    public static <O> WorkflowOutcomeAssert<O> assertThat(@Nullable RunOutcome<O> outcome) {
        return new WorkflowOutcomeAssert<>(outcome);
    }

    /** Creates a fluent assertion over a {@link VardeWorkflows} runtime. */
    public static WorkflowAdminAssert assertThat(@Nullable VardeWorkflows workflows) {
        return new WorkflowAdminAssert(workflows);
    }
}
