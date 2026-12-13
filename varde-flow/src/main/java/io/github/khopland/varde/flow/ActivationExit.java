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
    private final transient @Nullable Duration wakeAfter;

    private ActivationExit(String message, boolean crash, @Nullable Duration wakeAfter) {
        super(message, null, false, false);
        this.crash = crash;
        this.wakeAfter = wakeAfter;
    }

    /** Parks the run; it is activated again after {@code wakeAfter}, or only by a signal when null. */
    static ActivationExit park(@Nullable Duration wakeAfter) {
        return new ActivationExit(wakeAfter == null ? "Workflow parked until a signal arrives"
            : "Workflow parked for " + wakeAfter, false, wakeAfter);
    }

    static ActivationExit crash() {
        return new ActivationExit("Simulated crash after a journal write (FlowTester)", true, null);
    }

    boolean isCrash() {
        return crash;
    }

    @Nullable Duration wakeAfter() {
        return wakeAfter;
    }
}
