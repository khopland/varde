package io.github.khopland.varde.workflow;

import java.util.Objects;
import org.jetbrains.annotations.ApiStatus.Experimental;
import org.jspecify.annotations.Nullable;

/** How a run ended. */
@Experimental
public sealed interface RunOutcome<O> {

    record Completed<O>(@Nullable O output) implements RunOutcome<O> {}

    record Failed<O>(WorkflowError error) implements RunOutcome<O> {}

    record Cancelled<O>(@Nullable String reason) implements RunOutcome<O> {}

    record Terminated<O>(@Nullable String reason) implements RunOutcome<O> {}

    default RunStatus status() {
        return switch (this) {
            case Completed<O> _ -> RunStatus.COMPLETED;
            case Failed<O> _ -> RunStatus.FAILED;
            case Cancelled<O> _ -> RunStatus.CANCELLED;
            case Terminated<O> _ -> RunStatus.TERMINATED;
        };
    }

    /** Returns null for a run that has not ended. */
    static <O> @Nullable RunOutcome<O> of(
        RunStatus status, @Nullable O output, @Nullable WorkflowError error, @Nullable String reason
    ) {
        return switch (status) {
            case COMPLETED -> new Completed<>(output);
            case FAILED -> new Failed<>(Objects.requireNonNullElse(error, WorkflowError.UNKNOWN));
            case CANCELLED -> new Cancelled<>(reason);
            case TERMINATED -> new Terminated<>(reason);
            default -> null;
        };
    }
}
