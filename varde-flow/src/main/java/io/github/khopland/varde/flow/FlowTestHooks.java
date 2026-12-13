package io.github.khopland.varde.flow;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Fault injection for {@link FlowTester}; inert unless a test arms it. */
final class FlowTestHooks {

    private final Set<String> crashAfterEachWrite = ConcurrentHashMap.newKeySet();

    void armCrashes(String workflow, String businessKey) {
        crashAfterEachWrite.add(key(workflow, businessKey));
    }

    void disarmCrashes(String workflow, String businessKey) {
        crashAfterEachWrite.remove(key(workflow, businessKey));
    }

    /** True when an activation of this run should crash right after it recorded a journal entry. */
    boolean crashAfterWrite(String workflow, String businessKey) {
        return !crashAfterEachWrite.isEmpty() && crashAfterEachWrite.contains(key(workflow, businessKey));
    }

    private static String key(String workflow, String businessKey) {
        return workflow + '\u0000' + businessKey;
    }
}
