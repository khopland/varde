package io.github.khopland.varde.junit;

/** Leaves the code of a task whose node has died. An error, so that code which handles exceptions lets it through. */
final class SimulatedCrash extends Error {
    private static final long serialVersionUID = 1L;

    SimulatedCrash(String where) {
        super("VardeTester simulates that the node died " + where, null, false, false);
    }
}
