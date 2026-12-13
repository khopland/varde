package io.github.khopland.varde.flow;

import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * How a run ended; see {@link RunHandle#outcome()} and {@link RunHandle#awaitOutcome}.
 *
 * @param <O> workflow output type
 */
public sealed interface RunOutcome<O> {

    /** The workflow returned {@code output}. */
    record Completed<O>(@Nullable O output) implements RunOutcome<O> {}

    /** The workflow threw, and its activations were not retried any further. */
    record Failed<O>(FlowError error) implements RunOutcome<O> {
        public Failed {
            Objects.requireNonNull(error, "error");
        }
    }

    /** The run was cancelled. */
    record Cancelled<O>(@Nullable String reason) implements RunOutcome<O> {}

    /** The run was terminated by an operator. */
    record Terminated<O>(@Nullable String reason) implements RunOutcome<O> {}
}
