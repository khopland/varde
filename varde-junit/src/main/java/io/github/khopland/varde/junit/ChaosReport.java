package io.github.khopland.varde.junit;

import java.util.List;

/** What {@link VardeTester#withChaos} has done, in order. */
public record ChaosReport(long seed, List<String> injected) {

    public ChaosReport {
        injected = List.copyOf(injected);
    }

    @Override
    public String toString() {
        return "Chaos with seed " + seed + (injected.isEmpty() ? " injected nothing" : ":\n  " + String.join("\n  ", injected));
    }
}
