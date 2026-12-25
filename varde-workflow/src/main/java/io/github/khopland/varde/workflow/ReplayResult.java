package io.github.khopland.varde.workflow;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.jetbrains.annotations.ApiStatus.Experimental;

/**
 * What came of going through a run's journal with the code of a workflow, without executing a step. The code fits the run
 * if it reads all that the run has stored, has all the steps the run has done, and would not do a step before one that the
 * run has already done.
 *
 * @param recordedStatus the status the run had when its journal was taken
 * @param resumesAt the steps where the run would go on: one for each branch that has steps to do. Empty if the run has
 *     done all of them
 * @param patches what each {@code patched(...)} step has chosen, by its path: true if the run takes the new steps
 */
@Experimental
public record ReplayResult(
    UUID runId, String workflowName, String businessKey, RunStatus recordedStatus, List<String> resumesAt,
    Map<String, Boolean> patches, List<Problem> problems
) {

    public ReplayResult {
        resumesAt = List.copyOf(resumesAt);
        problems = List.copyOf(problems);
    }

    /** Why the code does not fit the run. */
    public enum Kind {
        /** A value that the run has stored, or its input, cannot be read with this code. The run would be stuck. */
        UNREADABLE,
        /** The code has a step before one that the run has done, which the run would do now. */
        OUT_OF_ORDER,
        /** The run has done a step that the code does not have, so what it has stored there is lost. */
        UNKNOWN_STEP,
        /** The method of a {@link Flow} makes other calls than the run has recorded. The run would be stuck. */
        CODE_CHANGED
    }

    /** {@code stepPath} is empty if the problem is not with one step. */
    public record Problem(Kind kind, String stepPath, String message) {}

    public boolean compatible() {
        return problems.isEmpty();
    }

    /** Throws an {@link AssertionError} that lists the problems, if there are any. */
    public ReplayResult assertCompatible() {
        if (!compatible()) {
            throw new AssertionError("The code of workflow '" + workflowName + "' does not fit run " + runId + " ('"
                + businessKey + "', " + recordedStatus + "):" + problems.stream().map(p -> "\n- " + p.kind() + ": " + p.message())
                .collect(Collectors.joining()));
        }
        return this;
    }
}
