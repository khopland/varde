package io.github.khopland.varde.workflow;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** Notes the steps that runs come to, those of child runs too, and makes one of them fail for good. For {@link WorkflowTester}. */
final class StepWatch {

    /** What a step fails with. No retry policy applies to it. */
    static final class FailedOnPurpose extends RuntimeException {
        private static final long serialVersionUID = 1L;

        FailedOnPurpose(Place place) {
            super("WorkflowTester makes step " + place + " fail", null, false, false);
        }
    }

    /** A step of the {@code run}th run of a workflow. The ids of runs are other ones each time. */
    record Place(String workflow, int run, String path) {
        @Override
        public String toString() {
            return "'" + path + "' of " + workflow + (run == 1 ? "" : " (its run no. " + run + ")");
        }
    }

    private record Seen(String workflow, int number) {}

    private final @Nullable Place failing;
    private final Map<UUID, Seen> runs = new LinkedHashMap<>();
    private final List<Place> places = new ArrayList<>();
    private boolean failed;

    StepWatch(@Nullable Place failing) {
        this.failing = failing;
    }

    synchronized void before(RunRow run, String path) {
        Seen seen = runs.get(run.id);
        if (seen == null) {
            seen = new Seen(run.workflow, 1 + (int) runs.values().stream().filter(other -> other.workflow.equals(run.workflow)).count());
            runs.put(run.id, seen);
        }
        Place place = new Place(run.workflow, seen.number, path);
        if (!places.contains(place)) {
            places.add(place);
        }
        if (place.equals(failing)) {
            failed = true;
            throw new FailedOnPurpose(place);
        }
    }

    synchronized List<Place> places() {
        return List.copyOf(places);
    }

    synchronized List<UUID> runs() {
        return List.copyOf(runs.keySet());
    }

    synchronized boolean hasFailed() {
        return failed;
    }
}
