package io.github.khopland.varde.workflow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/** Terminal outcome of a workflow run. */
public sealed interface RunOutcome<O> {

    RunStatus status();

    record Completed<O>(@Nullable O output) implements RunOutcome<O> {
        @Override
        public RunStatus status() {
            return RunStatus.COMPLETED;
        }
    }

    record Failed<O>(WorkflowError error) implements RunOutcome<O> {
        public Failed {
            Objects.requireNonNull(error, "error");
        }

        @Override
        public RunStatus status() {
            return RunStatus.FAILED;
        }
    }

    record Cancelled<O>(@Nullable String reason) implements RunOutcome<O> {
        @Override
        public RunStatus status() {
            return RunStatus.CANCELLED;
        }
    }

    record Terminated<O>(@Nullable String reason) implements RunOutcome<O> {
        @Override
        public RunStatus status() {
            return RunStatus.TERMINATED;
        }
    }
}
