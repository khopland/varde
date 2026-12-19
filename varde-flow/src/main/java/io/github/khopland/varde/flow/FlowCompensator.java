package io.github.khopland.varde.flow;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;
import io.github.khopland.varde.flow.FlowFn.ThrowingRunnable;
import io.github.khopland.varde.flow.FlowJournal.NewEntry;

import org.jspecify.annotations.Nullable;

import static io.github.khopland.varde.flow.FlowJournal.elapsedMs;
import static io.github.khopland.varde.flow.FlowJournal.text;
import static io.github.khopland.varde.flow.FlowJournal.textValue;

/** The compensations (saga steps) a {@link FlowContext} registered, and running them when the run fails. */
final class FlowCompensator {

    private static final String COMP_BRANCH = "comp";

    private sealed interface CompensationEntry {}

    /** {@code id} names the registration: its branch and its position there, the same on every replay. */
    private record Compensation(String id, String name, ThrowingRunnable action) implements CompensationEntry {}

    /**
     * What a losing branch of a race registered, read back from its journal when the run compensates. The branch may
     * still be running when the race is decided, and later activations do not run it at all.
     */
    private record LosingBranch(String path, ThrowingFunction<Flow, ?> branch) implements CompensationEntry {}

    private final FlowContext flow;
    private final FlowJournal journal;
    private final FlowRuntime rt;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final List<CompensationEntry> compensations = new ArrayList<>();
    private int registeredCompensations;
    private @Nullable List<Compensation> resolvedCompensations;

    FlowCompensator(FlowContext flow, FlowJournal journal, FlowRuntime rt, UUID runId, FlowStore.Activation activation) {
        this.flow = flow;
        this.journal = journal;
        this.rt = rt;
        this.runId = runId;
        this.activation = activation;
    }

    void compensate(String name, ThrowingRunnable action) {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(action, "action");
        if (name.isEmpty()) {
            throw new IllegalArgumentException("Compensation name must not be empty");
        }
        flow.enter("compensate");
        try {
            String ordinal = String.valueOf(++registeredCompensations);
            String branchPath = journal.branchPath();
            compensations.add(new Compensation(branchPath.isEmpty() ? ordinal : branchPath + ":" + ordinal, name,
                action));
        } finally {
            flow.exit();
        }
    }

    /** Takes over what a finished branch of a parallel block registered. */
    void adopt(FlowCompensator branch) {
        compensations.addAll(branch.compensations);
    }

    /** In branch order whoever won, so that every replay compensates in the same order. */
    <T> void addRace(int position, List<ThrowingFunction<Flow, T>> branches, int winner, FlowContext winnerFlow) {
        for (int i = 0; i < branches.size(); i++) {
            if (i == winner) {
                compensations.addAll(winnerFlow.compensator().compensations);
            } else {
                compensations.add(new LosingBranch(journal.childBranchPath(position, i), branches.get(i)));
            }
        }
    }

    boolean hasCompensations() throws Exception {
        return !resolveCompensations().isEmpty();
    }

    /**
     * Runs all registered compensations in LIFO order, journaling each in {@code branch_path = "comp"} under its id,
     * so retries and revivals skip already-completed compensations.
     */
    void runCompensations() throws Exception {
        Set<String> completed = new HashSet<>();
        int last = 0;
        for (FlowStore.Event event : flow.allJournals().getOrDefault(COMP_BRANCH, Map.of()).values()) {
            if (event.kind() == EventKind.COMPENSATION && event.seq() > 0) {
                completed.add(text(event));
                last = Math.max(last, event.seq());
            }
        }
        for (Compensation comp : resolveCompensations().reversed()) {
            if (completed.contains(comp.id())) {
                continue;
            }
            long started = System.nanoTime();
            String key = runId + ":" + activation.generation() + ":" + COMP_BRANCH + ":" + comp.id();
            ScopedValue.where(FlowScope.IDEMPOTENCY_KEY, key).call(() -> FlowScope.callWithoutStaging(() -> {
                comp.action().run();
                return null;
            }));
            journal.record(COMP_BRANCH, List.of(new NewEntry(++last, EventKind.COMPENSATION, comp.name(),
                textValue(String.class, comp.id()), elapsedMs(started))), null);
        }
    }

    /** The registered compensations, with those of the losing branches of races in place. */
    private List<Compensation> resolveCompensations() throws Exception {
        List<Compensation> resolved = resolvedCompensations;
        if (resolved == null) {
            Map<String, Map<Integer, FlowStore.Event>> journals = flow.allJournals();
            if (!journal.replayOnly() && compensations.stream().anyMatch(LosingBranch.class::isInstance)) {
                journal.awaitCommits();
                journals = rt.flowStore().reloadJournal(runId, activation.activation(), activation.generation());
                if (journals == null) {
                    throw flow.abort(journal.fenceLost("compensations"));
                }
            }
            resolved = new ArrayList<>();
            resolveCompensations(compensations, journals, resolved);
            resolvedCompensations = resolved;
        }
        return resolved;
    }

    private void resolveCompensations(List<CompensationEntry> entries,
                                      Map<String, Map<Integer, FlowStore.Event>> journals, List<Compensation> into)
        throws Exception {
        for (CompensationEntry entry : entries) {
            switch (entry) {
                case Compensation compensation -> into.add(compensation);
                case LosingBranch(String path, ThrowingFunction<Flow, ?> branch) -> {
                    FlowContext loser = flow.replayBranch(path, journals);
                    switch (loser.runBranch(branch).error()) {
                        case FenceLostException lost -> throw lost;
                        case CheckpointException code -> throw code;
                        case InterruptedException interrupted -> throw interrupted;
                        // it stopped at the first entry it did not record, or failed as it did before
                        case null -> { }
                        case ActivationExit _ -> { }
                        case Exception _ -> { }
                        case Error error -> throw error;
                        case Throwable other -> throw new IllegalStateException("Unexpected branch error", other);
                    }
                    resolveCompensations(loser.compensator().compensations, journals, into);
                }
            }
        }
    }
}
