package io.github.khopland.varde.flow;

import java.time.Duration;

import org.jspecify.annotations.Nullable;

/**
 * Unwinds workflow code to end an activation early: to park the run until a timer is due or a signal arrives, or (in
 * {@link FlowTester#crashAfterEachStep}) to simulate a crash. An {@link Error} so that {@code catch (Exception e)}
 * in workflow code does not swallow it; it carries no stack trace.
 */
final class ActivationExit extends Error {

    private final boolean crash;
    private final boolean replayStopped;
    private final transient @Nullable Duration wakeAfter;
    private final transient CheckpointValues.@Nullable Stored continueAsNewInput;

    private ActivationExit(String message, boolean crash, boolean replayStopped, @Nullable Duration wakeAfter,
                           CheckpointValues.@Nullable Stored continueAsNewInput) {
        super(message, null, false, false);
        this.crash = crash;
        this.replayStopped = replayStopped;
        this.wakeAfter = wakeAfter;
        this.continueAsNewInput = continueAsNewInput;
    }

    /** Parks the run; it is activated again after {@code wakeAfter}, or only by a signal when null. */
    static ActivationExit park(@Nullable Duration wakeAfter) {
        return new ActivationExit(wakeAfter == null ? "Workflow parked until a signal arrives"
            : "Workflow parked for " + wakeAfter, false, false, wakeAfter, null);
    }

    static ActivationExit crash() {
        return new ActivationExit("Simulated crash after a journal write (FlowTester)", true, false, null, null);
    }

    /** Stops a replay-only pass (used to collect registered compensations) at the first unrecorded step. */
    static ActivationExit replayStopped() {
        return new ActivationExit("Stopped replay-only pass at first unrecorded step", false, true, null, null);
    }

    /** Stops a parallel branch whose block ended without it. The block's own outcome counts, so this parks nothing. */
    static ActivationExit abandoned() {
        return new ActivationExit("The parallel block ended without this branch", false, false, null, null);
    }

    /** Ends the current generation and starts the next generation with {@code nextInput}. */
    static ActivationExit continueAsNew(CheckpointValues.Stored nextInput) {
        return new ActivationExit("Workflow continuing as new generation", false, false, null, nextInput);
    }

    boolean isCrash() {
        return crash;
    }

    boolean isReplayStopped() {
        return replayStopped;
    }

    boolean isContinueAsNew() {
        return continueAsNewInput != null;
    }

    CheckpointValues.@Nullable Stored continueAsNewInput() {
        return continueAsNewInput;
    }

    @Nullable Duration wakeAfter() {
        return wakeAfter;
    }
}
