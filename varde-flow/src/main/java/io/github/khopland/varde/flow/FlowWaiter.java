package io.github.khopland.varde.flow;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;

import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.flow.FlowChildren.ChildDone;
import io.github.khopland.varde.flow.FlowChildren.ChildPoll;
import io.github.khopland.varde.flow.FlowJournal.NewEntry;

import org.jspecify.annotations.Nullable;

import static io.github.khopland.varde.flow.FlowJournal.text;
import static io.github.khopland.varde.flow.FlowJournal.textValue;

/** The waits of a {@link FlowContext}: timers, signals and composite {@link Wait}s. */
final class FlowWaiter {

    /** Name of the entry that resolves a wait by its timer or deadline. */
    private static final String TIMEOUT = "timeout";
    private static final int SIGNAL_BATCH = 100;

    private final FlowContext flow;
    private final FlowJournal journal;
    private final FlowRuntime rt;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final FlowChildren children;

    FlowWaiter(FlowContext flow, FlowJournal journal, FlowRuntime rt, UUID runId, FlowStore.Activation activation,
               FlowChildren children) {
        this.flow = flow;
        this.journal = journal;
        this.rt = rt;
        this.runId = runId;
        this.activation = activation;
        this.children = children;
    }

    void timer(String name, Supplier<Instant> target) {
        flow.enter(name);
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.TIMER, name);
            Instant due;
            if (recorded != null) {
                due = Instant.parse(text(recorded));
            } else {
                due = target.get();
                journal.record(position, EventKind.TIMER, name, textValue(Instant.class, due.toString()), 0, null);
            }
            Instant now = rt.now();
            if (now.isBefore(due)) {
                if (journal.replayOnly()) {
                    throw flow.abort(ActivationExit.replayStopped());
                }
                throw flow.abort(ActivationExit.park(Duration.between(now, due)));
            }
        } finally {
            flow.exit();
        }
    }

    /**
     * A wait takes two journal positions: the first records that the wait was reached, with its deadline (so a
     * {@link Wait#timer} counts from the first visit); the second records how it ended (the received signal, or a
     * timeout). Both are written together when the wait can be decided at once.
     */
    WaitResult awaitAny(List<Wait> waits) {
        Objects.requireNonNull(waits, "waits");
        if (waits.isEmpty()) {
            throw new IllegalArgumentException("awaitAny needs at least one Wait");
        }
        List<Wait.Signal<?>> signals = new ArrayList<>();
        List<Wait.Child<?>> children = new ArrayList<>();
        StringJoiner joined = new StringJoiner("|");
        for (Wait wait : waits) {
            switch (Objects.requireNonNull(wait, "wait")) {
                case Wait.Signal<?> signal -> {
                    signals.add(signal);
                    joined.add(signal.signalName());
                }
                case Wait.Timer _ -> joined.add("timer");
                case Wait.Deadline _ -> joined.add("deadline");
                case Wait.Child<?> child -> {
                    children.add(child);
                    joined.add("child:" + child.handle().workflowName());
                }
            }
        }
        String name = joined.toString();
        flow.enter(name);
        try {
            int openPosition = journal.next();
            int resultPosition = journal.next();
            FlowStore.Event opened = journal.recorded(openPosition, EventKind.WAIT_ANY, name);
            Instant deadline;
            List<NewEntry> entries = new ArrayList<>(2);
            if (opened != null) {
                String text = text(opened);
                deadline = text.isEmpty() ? null : Instant.parse(text);
                FlowStore.Event result = journal.entry(resultPosition);
                if (result != null) {
                    return replayWait(result, name, signals, children, deadline);
                }
                if (journal.replayOnly()) {
                    throw flow.abort(ActivationExit.replayStopped());
                }
            } else {
                deadline = deadline(waits, rt.now());
                entries.add(new NewEntry(openPosition, EventKind.WAIT_ANY, name,
                    textValue(Instant.class, deadline == null ? "" : deadline.toString()), 0));
            }

            Duration poll = null;
            for (Wait.Child<?> childWait : children) {
                ChildPoll<?> child = this.children.pollChild(childWait.handle());
                ChildDone<?> done = child.done();
                if (done != null) {
                    entries.add(this.children.childDoneEntry(resultPosition, childWait.handle(), done));
                    journal.record(entries, null);
                    return new WaitResult.ChildFinished(childWait.handle(), done.outcome());
                }
                if (!child.wakesThisRun()) {
                    poll = FlowChildren.FOREIGN_CHILD_POLL;
                }
            }

            while (true) {
                Candidate match = signals.isEmpty() ? null : nextSignal(signals);
                if (match == null) {
                    break;
                }
                List<NewEntry> received = new ArrayList<>(entries);
                received.add(new NewEntry(resultPosition, EventKind.SIGNAL, match.condition().signalName(),
                    match.signal().payload(), 0));
                long signalId = match.signal().id();
                Instant now = rt.now();
                try {
                    journal.record(received, conn -> {
                        if (!rt.flowStore().consumeSignal(conn, runId, signalId, activation.generation(),
                            journal.branchPath(),
                            resultPosition, now)) {
                            throw new SignalTakenException();
                        }
                    });
                } catch (SignalTakenException _) {
                    continue; // a parallel branch took it first: look for the next one
                }
                return new WaitResult.Signalled(match.condition().signalType(), match.condition().signalName(),
                    match.payload());
            }
            Instant now = rt.now();
            if (deadline != null && !now.isBefore(deadline)) {
                entries.add(new NewEntry(resultPosition, EventKind.TIMER, TIMEOUT, CheckpointValues.voidResult(), 0));
                journal.record(entries, null);
                return new WaitResult.TimedOut(deadline);
            }
            if (!entries.isEmpty()) {
                journal.record(entries, null);
            }
            Duration untilDeadline = deadline == null ? null : Duration.between(now, deadline);
            throw flow.abort(ActivationExit.park(earliest(untilDeadline, poll)));
        } finally {
            flow.exit();
        }
    }

    static @Nullable Duration earliest(@Nullable Duration a, @Nullable Duration b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return a.compareTo(b) <= 0 ? a : b;
    }

    /** Rolls back a wait whose signal another branch of the run consumed first. */
    static final class SignalTakenException extends RuntimeException {
        SignalTakenException() {
            super("The signal was already consumed", null, false, false);
        }
    }

    static @Nullable Instant deadline(List<Wait> waits, Instant now) {
        Instant earliest = null;
        for (Wait wait : waits) {
            Instant at = switch (wait) {
                case Wait.Timer timer -> now.plus(timer.duration());
                case Wait.Deadline deadline -> deadline.instant();
                case Wait.Signal<?> _ -> null;
                case Wait.Child<?> _ -> null;
            };
            if (at != null && (earliest == null || at.isBefore(earliest))) {
                earliest = at;
            }
        }
        return earliest;
    }

    WaitResult replayWait(FlowStore.Event result, String name, List<Wait.Signal<?>> signals,
                                  List<Wait.Child<?>> children, @Nullable Instant deadline) {
        if (result.kind() == EventKind.SIGNAL) {
            for (Wait.Signal<?> signal : signals) {
                if (signal.signalName().equals(result.name())) {
                    return new WaitResult.Signalled(signal.signalType(), signal.signalName(),
                        decodeSignal(signal.signalType(), signal.signalName(), result.value()));
                }
            }
        } else if (result.kind() == EventKind.TIMER && TIMEOUT.equals(result.name()) && deadline != null) {
            return new WaitResult.TimedOut(deadline);
        } else if (result.kind() == EventKind.CHILD_DONE) {
            for (Wait.Child<?> child : children) {
                if (child.handle().runId().toString().equals(result.name())) {
                    return new WaitResult.ChildFinished(child.handle(),
                        this.children.decodeChildDone(child.handle(), result));
                }
            }
        }
        throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + flow.workflowName() + "' recorded "
            + result.kind().describe(result.name()) + " at position " + result.seq() + " as the result of wait '"
            + name + "', which the workflow no longer waits for"));
    }

    /** A pending signal one of the waits takes. */
    record Candidate(Wait.Signal<?> condition, FlowStore.PendingSignal signal, @Nullable Object payload) {}

    /** The oldest unconsumed signal that one of {@code waits} takes (the first matching wait in order), or null. */
    @Nullable Candidate nextSignal(List<Wait.Signal<?>> waits) {
        Set<String> names = new LinkedHashSet<>();
        for (Wait.Signal<?> wait : waits) {
            names.add(wait.signalName());
        }
        String[] wanted = names.toArray(String[]::new);
        long after = 0;
        while (true) {
            List<FlowStore.PendingSignal> batch;
            try {
                batch = rt.flowStore().pendingSignals(runId, wanted, after, SIGNAL_BATCH);
            } catch (SQLException e) {
                throw flow.abort(new VardeException("Failed to read the signals of run " + runId, e));
            }
            for (FlowStore.PendingSignal pending : batch) {
                after = pending.id();
                for (Wait.Signal<?> wait : waits) {
                    if (!wait.signalName().equals(pending.name())) {
                        continue;
                    }
                    Object payload = decodeSignal(wait.signalType(), wait.signalName(), pending.payload());
                    if (accepts(wait, payload)) {
                        return new Candidate(wait, pending, payload);
                    }
                }
            }
            if (batch.size() < SIGNAL_BATCH) {
                return null;
            }
        }
    }

    @SuppressWarnings("unchecked")
    static boolean accepts(Wait.Signal<?> wait, @Nullable Object payload) {
        return ((Predicate<@Nullable Object>) wait.predicate()).test(payload);
    }

    @Nullable Object decodeSignal(Class<?> signalType, String signalName, CheckpointValues.Stored payload) {
        try {
            return rt.values().decode("signal '" + signalName + "'", payload,
                CheckpointValues.Declared.exact(signalType), rt.engineCodecs());
        } catch (CheckpointException e) {
            throw flow.abort(e);
        }
    }
}
