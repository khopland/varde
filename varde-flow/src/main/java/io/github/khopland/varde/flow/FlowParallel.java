package io.github.khopland.varde.flow;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;

import io.github.khopland.varde.flow.FlowFn.ThrowingFunction;

import org.jspecify.annotations.Nullable;

import static io.github.khopland.varde.flow.FlowJournal.textValue;

/** The parallel blocks of a {@link FlowContext}: {@code all}, {@code mapParallel} and {@code race}. */
final class FlowParallel {

    private final FlowContext flow;
    private final FlowJournal journal;
    private final UUID runId;

    FlowParallel(FlowContext flow, FlowJournal journal, UUID runId) {
        this.flow = flow;
        this.journal = journal;
        this.runId = runId;
    }

    record BranchOutcome<T>(@Nullable T value, @Nullable Throwable error) {}

    record RunningBranch<T>(FlowContext flow, FutureTask<BranchOutcome<T>> result) {}

    static <T> RunningBranch<T> start(FlowContext flow, Callable<BranchOutcome<T>> branch) {
        FutureTask<BranchOutcome<T>> result = new FutureTask<>(branch);
        Thread.ofVirtual().name("varde-flow-branch-" + flow.branchPath()).start(result);
        return new RunningBranch<>(flow, result);
    }

    /** Abandons and interrupts the branches that still run, without waiting for them. */
    static <T> void stop(List<RunningBranch<T>> branches) {
        for (RunningBranch<T> branch : branches) {
            branch.flow().abandoned = true;
        }
        for (RunningBranch<T> branch : branches) {
            branch.result().cancel(true);
        }
    }

    static <T> void requireBranches(List<ThrowingFunction<Flow, T>> branches) {
        for (int i = 0; i < branches.size(); i++) {
            Objects.requireNonNull(branches.get(i), "branch[" + i + "]");
        }
    }

    <T> List<T> runParallelAll(String name, List<ThrowingFunction<Flow, T>> branches, int maxConcurrency)
        throws Exception {
        flow.enter(name);
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.peekRecorded(position, EventKind.PARALLEL, name);
            int count = branches.size();
            if (recorded != null) {
                int expected = journal.parseIntMarker(recorded, name, position);
                if (expected != count) {
                    throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + flow.workflowName()
                        + "' recorded parallel block '" + name + "' with " + expected + " branch(es) at position "
                        + position + ", but now has " + count));
                }
            }
            if (count == 0) {
                if (recorded == null) {
                    if (journal.replayOnly()) {
                        throw flow.abort(ActivationExit.replayStopped());
                    }
                    journal.record(position, EventKind.PARALLEL, name, textValue(Integer.class, "0"), 0, null);
                }
                return List.of();
            }
            requireBranches(branches);

            Semaphore permits = new Semaphore(Math.min(maxConcurrency, count));
            List<RunningBranch<T>> running = new ArrayList<>(count);
            List<BranchOutcome<T>> outcomes = new ArrayList<>(count);
            try {
                for (int i = 0; i < count; i++) {
                    ThrowingFunction<Flow, T> branch = branches.get(i);
                    FlowContext sub = flow.branch(journal.childBranchPath(position, i));
                    running.add(start(sub, () -> {
                        permits.acquire();
                        try {
                            return sub.runBranch(branch);
                        } finally {
                            permits.release();
                        }
                    }));
                }
                for (RunningBranch<T> branch : running) {
                    outcomes.add(branch.result().get());
                }
            } finally {
                stop(running);
            }
            for (RunningBranch<T> branch : running) {
                flow.compensator().adopt(branch.flow().compensator());
            }
            throwBranchFailure(outcomes, false);

            if (recorded == null) {
                if (journal.replayOnly()) {
                    throw flow.abort(ActivationExit.replayStopped());
                }
                journal.record(position, EventKind.PARALLEL, name, textValue(Integer.class, String.valueOf(count)), 0,
                    null);
            }
            List<T> results = new ArrayList<>(count);
            for (BranchOutcome<T> outcome : outcomes) {
                results.add(outcome.value());
            }
            return Collections.unmodifiableList(results);
        } finally {
            flow.exit();
        }
    }

    /**
     * Ends the block as its branches did, if any of them did not succeed. A failure and a parked branch can meet: for
     * {@code race} the run parks, since the parked branch may still win; otherwise the failure counts.
     */
    <T> void throwBranchFailure(List<BranchOutcome<T>> outcomes, boolean race) throws Exception {
        RuntimeException fatal = null;
        ActivationExit crash = null;
        ActivationExit replayStop = race && journal.replayOnly() ? ActivationExit.replayStopped() : null;
        Exception failure = null;
        boolean parked = false;
        Duration wakeAfter = null;
        for (BranchOutcome<T> outcome : outcomes) {
            switch (outcome.error()) {
                case null -> { }
                case FenceLostException lost -> fatal = fatal == null ? lost : fatal;
                case CheckpointException code -> fatal = fatal == null ? code : fatal;
                case ActivationExit exit when exit.isCrash() -> crash = exit;
                case ActivationExit exit when exit.isReplayStopped() -> replayStop = exit;
                case ActivationExit exit -> {
                    parked = true;
                    wakeAfter = FlowWaiter.earliest(wakeAfter, exit.wakeAfter());
                }
                case Exception e -> failure = failure == null ? e : failure;
                case Error e -> throw e;
                default -> throw new IllegalStateException("Unexpected branch error", outcome.error());
            }
        }
        if (fatal != null) {
            throw flow.abort(fatal);
        }
        if (crash != null) {
            throw flow.abort(crash);
        }
        if (replayStop != null) {
            throw flow.abort(replayStop);
        }
        if (failure != null && !(race && parked)) {
            throw failure;
        }
        if (parked) {
            throw flow.abort(ActivationExit.park(wakeAfter));
        }
    }

    <T> @Nullable T race(List<ThrowingFunction<Flow, T>> branches) throws Exception {
        Objects.requireNonNull(branches, "branches");
        if (branches.isEmpty()) {
            throw new IllegalArgumentException("race requires at least one branch");
        }
        String name = "race";
        flow.enter(name);
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.peekRecorded(position, EventKind.PARALLEL, name);
            if (recorded != null) {
                int winnerIdx = journal.parseIntMarker(recorded, name, position);
                if (winnerIdx < 0 || winnerIdx >= branches.size()) {
                    throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + flow.workflowName()
                        + "' recorded race winner " + winnerIdx + " at position " + position + ", but only "
                        + branches.size() + " branch(es) exist"));
                }
                FlowContext sub = flow.branch(journal.childBranchPath(position, winnerIdx));
                BranchOutcome<T> outcome = sub.runBranch(branches.get(winnerIdx));
                flow.compensator().addRace(position, branches, winnerIdx, sub);
                if (outcome.error() != null) {
                    rethrowBranchError(outcome.error());
                }
                return outcome.value();
            }
            requireBranches(branches);

            record Finished<T>(int index, BranchOutcome<T> outcome) {}
            BlockingQueue<Finished<T>> finished = new LinkedBlockingQueue<>();
            List<RunningBranch<T>> running = new ArrayList<>(branches.size());
            List<BranchOutcome<T>> outcomes = new ArrayList<>(branches.size());
            Finished<T> winner = null;
            try {
                for (int i = 0; i < branches.size(); i++) {
                    int index = i;
                    FlowContext sub = flow.branch(journal.childBranchPath(position, index));
                    running.add(start(sub, () -> {
                        BranchOutcome<T> outcome = sub.runBranch(branches.get(index));
                        finished.add(new Finished<>(index, outcome));
                        return outcome;
                    }));
                }
                while (winner == null && outcomes.size() < running.size()) {
                    Finished<T> next = finished.take();
                    outcomes.add(next.outcome());
                    if (next.outcome().error() == null && !journal.replayOnly()) {
                        winner = next;
                    }
                }
            } finally {
                stop(running);
            }

            if (winner != null) {
                flow.compensator().addRace(position, branches, winner.index(), running.get(winner.index()).flow());
                journal.record(position, EventKind.PARALLEL, name, textValue(Integer.class, String.valueOf(winner.index())),
                    0, null);
                return winner.outcome().value();
            }
            for (RunningBranch<T> branch : running) {
                flow.compensator().adopt(branch.flow().compensator());
            }
            throwBranchFailure(outcomes, true);
            throw new IllegalStateException("race ended without a winner or error");
        } finally {
            flow.exit();
        }
    }

    void rethrowBranchError(Throwable err) throws Exception {
        switch (err) {
            case ActivationExit exit -> throw flow.abort(exit);
            case FenceLostException fl -> throw flow.abort(fl);
            case CheckpointException cp -> throw flow.abort(cp);
            case Exception ex -> throw ex;
            case Error e -> throw e;
            default -> throw new IllegalStateException("Unexpected branch error", err);
        }
    }
}
