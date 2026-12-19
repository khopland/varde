package io.github.khopland.varde.workflow;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Test-only hook for {@link WorkflowTester#crashAfterEachStep}: throws a simulated crash right after
 * each newly recorded checkpoint on an armed {@code (workflowName, businessKey)} run.
 */
final class WorkflowTestHooks {

    static final class SimulatedCrashException extends RuntimeException {
        SimulatedCrashException(String stepPath) {
            super("Simulated crash after step '" + stepPath + "'");
        }
    }

    private record ArmedKey(String workflowName, String businessKey) {}

    private final Set<ArmedKey> armed = ConcurrentHashMap.newKeySet();

    void armCrashes(String workflowName, String businessKey) {
        armed.add(new ArmedKey(workflowName, businessKey));
    }

    void disarmCrashes(String workflowName, String businessKey) {
        armed.remove(new ArmedKey(workflowName, businessKey));
    }

    boolean isArmed(String workflowName, String businessKey) {
        return armed.contains(new ArmedKey(workflowName, businessKey));
    }

    void afterCheckpoint(String workflowName, String businessKey, String stepPath) {
        if (isArmed(workflowName, businessKey)) {
            throw new SimulatedCrashException(stepPath);
        }
    }
}
