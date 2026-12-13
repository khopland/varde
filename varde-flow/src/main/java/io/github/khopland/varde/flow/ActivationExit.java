package io.github.khopland.varde.flow;

import java.time.Duration;

import org.jspecify.annotations.Nullable;

/**
 * Unwinds workflow code to end an activation early: to park the run until a timer is due, or (in
 * {@link FlowTester#crashAfterEachStep}) to simulate a crash. An {@link Error} so that {@code catch (Exception e)}
 * in workflow code does not swallow it; it carries no stack trace.
 */
final class ActivationExit extends Error {

    private final transient @Nullable Duration park;

    private ActivationExit(String message, @Nullable Duration park) {
        super(message, null, false, false);
        this.park = park;
    }

    static ActivationExit park(Duration delay) {
        return new ActivationExit("Workflow parked for " + delay, delay);
    }

    static ActivationExit crash() {
        return new ActivationExit("Simulated crash after a journal write (FlowTester)", null);
    }

    /** How long the run waits, or null for a simulated crash. */
    @Nullable Duration park() {
        return park;
    }
}
