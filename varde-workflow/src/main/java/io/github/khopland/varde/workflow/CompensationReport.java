package io.github.khopland.varde.workflow;

import java.util.List;
import org.jetbrains.annotations.ApiStatus.Experimental;

/** What became of the runs in which {@link WorkflowScenario#assertCompensates} let a step fail, one for each step. */
@Experimental
public record CompensationReport(List<Failure> failures) {

    /**
     * A run in which one step failed.
     *
     * @param number its place among the steps, from 1
     * @param step the step that failed, and its workflow
     * @param handled the run completed all the same, since the workflow handles the failure
     * @param undone the steps that were undone, in the order in which that happened
     * @param kept the steps that had completed and were not undone, since they have no compensation
     */
    public record Failure(int number, String step, boolean handled, List<String> undone, List<String> kept) {
        public Failure {
            undone = List.copyOf(undone);
            kept = List.copyOf(kept);
        }

        @Override
        public String toString() {
            return number + ". " + step + (handled ? " failed, and the workflow handled that" : " failed")
                + ": undid " + undone + ", kept " + kept;
        }
    }

    public CompensationReport {
        failures = List.copyOf(failures);
    }

    @Override
    public String toString() {
        return String.join("\n", failures.stream().map(Failure::toString).toList());
    }
}
