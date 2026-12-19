package io.github.khopland.varde.flow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import io.github.khopland.varde.TaskDraft;
import io.github.khopland.varde.Varde;
import io.github.khopland.varde.VardeException;
import io.github.khopland.varde.flow.FlowJournal.NewEntry;

import org.jspecify.annotations.Nullable;

import static io.github.khopland.varde.flow.FlowJournal.elapsedMs;
import static io.github.khopland.varde.flow.FlowJournal.rollbackQuietly;
import static io.github.khopland.varde.flow.FlowJournal.text;
import static io.github.khopland.varde.flow.FlowJournal.textValue;

/** The child workflows of a {@link FlowContext}: starting them and learning how they ended. */
final class FlowChildren {

    /** How often a run looks at a child that another run started, and which therefore wakes only that run. */
    static final Duration FOREIGN_CHILD_POLL = Duration.ofSeconds(30);

    private final FlowContext flow;
    private final FlowJournal journal;
    private final FlowRuntime rt;
    private final UUID runId;
    private final FlowStore.Activation activation;

    FlowChildren(FlowContext flow, FlowJournal journal, FlowRuntime rt, UUID runId, FlowStore.Activation activation) {
        this.flow = flow;
        this.journal = journal;
        this.rt = rt;
        this.runId = runId;
        this.activation = activation;
    }

    <I, O> ChildHandle<O> startChildDescriptor(WorkflowDescriptor<I, O> child, @Nullable I input, ChildOptions options) {
        Objects.requireNonNull(child, "child");
        Objects.requireNonNull(options, "options");
        String stepName = "child:" + child.name();
        flow.enter(stepName);
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.CHILD_START, stepName);
            if (recorded != null) {
                return parseChildHandle(text(recorded), child, position, stepName);
            }
            WorkflowDefinition<?, ?> childDef = rt.definition(child.name());
            if (childDef == null) {
                throw new IllegalArgumentException("Child workflow '" + child.name() + "' is not registered");
            }
            if (!childDef.descriptor().equals(child)) {
                throw new IllegalArgumentException("Child workflow '" + child.name() + "' is registered as "
                    + childDef.descriptor() + ", not " + child);
            }
            Varde varde = rt.varde();
            if (varde == null) {
                throw new IllegalStateException("VardeFlows is not bound to a Varde engine");
            }
            String businessKey = options.businessKey() != null
                ? options.businessKey()
                : runId + ":" + (activation.generation() == 0 ? "" : "g" + activation.generation() + ":")
                    + journal.branchPath() + ":" + position;
            StartOptions startOpts = options.startOptions();
            KeyUniqueness uniqueness = startOpts.keyUniqueness() != null
                ? startOpts.keyUniqueness()
                : childDef.options().keyUniqueness();
            short uniquenessMode = switch (uniqueness) {
                case KeyUniqueness.Forever _ -> 0;
                case KeyUniqueness.WhileOpen _ -> 1;
                case KeyUniqueness.ForDuration _ -> 2;
            };
            Long windowMs = uniqueness instanceof KeyUniqueness.ForDuration(Duration w) ? w.toMillis() : null;
            CheckpointValues.Stored encodedInput = journal.encode("input of child workflow '" + child.name() + "'", input,
                CheckpointValues.Declared.exact(child.inputType().type()));

            long started = System.nanoTime();
            FlowStore store = rt.flowStore();
            UUID actualChildId = null;
            Varde.Pusher pusher = null;
            boolean pushed = false;
            try (Connection conn = store.dataSource().getConnection()) {
                boolean autoCommit = conn.getAutoCommit();
                conn.setAutoCommit(false);
                try {
                    Instant now = rt.now();
                    if (!store.fence(conn, runId, activation.activation(), now)) {
                        conn.rollback();
                        throw flow.abort(journal.fenceLost(stepName));
                    }
                    for (int attempt = 0; attempt < 3 && actualChildId == null; attempt++) {
                        UUID existing = store.findClaimingRun(conn, childDef.name(), businessKey, now);
                        if (existing != null) {
                            actualChildId = existing;
                            break;
                        }
                        UUID candidateId = UUID.randomUUID();
                        FlowStore.NewChildRun newChild = new FlowStore.NewChildRun(
                            candidateId, childDef.name(), businessKey, uniquenessMode, windowMs,
                            childDef.options().version(), runId, journal.branchPath(), position,
                            options.onParentCancel().code(), encodedInput, now);
                        if (store.insertChildRun(conn, newChild)) {
                            actualChildId = candidateId;
                            pusher = varde.on(conn);
                            TaskDraft.Builder<String> driver = childDef.wakeUp(candidateId);
                            if (startOpts.delay() != null) {
                                driver.delay(startOpts.delay());
                            } else if (startOpts.runAt() != null) {
                                driver.runAt(startOpts.runAt());
                            }
                            pusher.push(driver.build());
                            pushed = true;
                        }
                    }
                    if (actualChildId == null) {
                        throw new VardeException("Could not start or find child workflow '" + child.name()
                            + "' for key '" + businessKey + "'");
                    }
                    CheckpointValues.Stored eventValue = textValue(ChildHandle.class,
                        actualChildId + "|" + businessKey);
                    store.insertEvent(conn, runId, activation.generation(), journal.branchPath(), position,
                        EventKind.CHILD_START,
                        stepName, eventValue, elapsedMs(started), now);
                    journal.commit(conn::commit);
                } catch (Throwable t) {
                    rollbackQuietly(conn, t);
                    throw t;
                } finally {
                    FlowStore.restoreAutoCommit(conn, autoCommit);
                }
            } catch (SQLException e) {
                throw flow.abort(new VardeException("Failed to start child workflow '" + child.name()
                    + "' from run " + runId, e));
            }
            if (pushed && pusher != null) {
                pusher.afterCommit();
            }
            journal.progressed();
            return new ChildHandle<>(actualChildId, child, businessKey);
        } finally {
            flow.exit();
        }
    }

    <O> RunOutcome<O> awaitChildOutcome(ChildHandle<O> child) {
        Objects.requireNonNull(child, "child");
        String stepName = child.runId().toString();
        flow.enter("awaitChild:" + child.workflowName());
        try {
            int position = journal.next();
            FlowStore.Event recorded = journal.recorded(position, EventKind.CHILD_DONE, stepName);
            if (recorded != null) {
                return decodeChildDone(child, recorded);
            }
            ChildPoll<O> poll = pollChild(child);
            ChildDone<O> done = poll.done();
            if (done == null) {
                throw flow.abort(ActivationExit.park(poll.wakesThisRun() ? null : FOREIGN_CHILD_POLL));
            }
            journal.record(List.of(childDoneEntry(position, child, done)), null);
            return done.outcome();
        } finally {
            flow.exit();
        }
    }

    <O> @Nullable O awaitChild(ChildHandle<O> child) {
        RunOutcome<O> outcome = awaitChildOutcome(child);
        return switch (outcome) {
            case RunOutcome.Completed<O> completed -> completed.output();
            case RunOutcome.Failed<O> failed -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") failed: " + failed.error(),
                failed);
            case RunOutcome.Cancelled<O> cancelled -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") was cancelled"
                    + (cancelled.reason() != null ? ": " + cancelled.reason() : ""),
                cancelled);
            case RunOutcome.Terminated<O> terminated -> throw new FlowFailedException(
                "Child workflow '" + child.workflowName() + "' (" + child.runId() + ") was terminated",
                terminated);
        };
    }

    record ChildDone<O>(RunOutcome<O> outcome, FlowStore.Result raw) {}

    /**
     * {@code wakesThisRun} is false for a child with a business key that already named a run when this one started it:
     * that run wakes its own parent, if it has one, so this run has to look again by itself.
     */
    record ChildPoll<O>(@Nullable ChildDone<O> done, boolean wakesThisRun) {}

    @SuppressWarnings({"unchecked", "NullAway"})
    <O> ChildPoll<O> pollChild(ChildHandle<O> child) {
        FlowStore.Result raw;
        try {
            raw = rt.flowStore().readResult(child.runId());
        } catch (SQLException e) {
            throw flow.abort(new VardeException("Failed to read child run " + child.runId(), e));
        }
        if (raw == null) {
            throw flow.abort(new VardeException("Child run " + child.runId() + " of workflow '" + child.workflowName()
                + "' no longer exists, so run " + runId + " cannot learn how it ended"));
        }
        if (!raw.status().isTerminal()) {
            return new ChildPoll<>(null, runId.equals(raw.parentRunId()));
        }
        RunOutcome<O> outcome = switch (raw.status()) {
            case COMPLETED -> {
                O value;
                if (raw.outputContentType() == null || CheckpointValues.VOID.equals(raw.outputContentType())) {
                    value = null;
                } else {
                    CheckpointValues.Stored stored = new CheckpointValues.Stored(null, raw.outputContentType(),
                        raw.output() != null ? raw.output() : new byte[0]);
                    try {
                        value = (O) rt.values().decode("output of child workflow '" + child.workflowName() + "'",
                            stored, CheckpointValues.Declared.exact(child.outputType().type()), rt.engineCodecs());
                    } catch (CheckpointException e) {
                        throw flow.abort(e);
                    }
                }
                yield new RunOutcome.Completed<>(value);
            }
            case FAILED -> new RunOutcome.Failed<>(raw.error() != null
                ? raw.error() : new FlowError("unknown", "Child workflow failed", ""));
            case CANCELLED -> new RunOutcome.Cancelled<>(raw.cancelReason());
            case TERMINATED -> new RunOutcome.Terminated<>(raw.cancelReason());
            default -> throw new IllegalStateException("Non-terminal child status: " + raw.status());
        };
        return new ChildPoll<>(new ChildDone<>(outcome, raw), true);
    }

    NewEntry childDoneEntry(int position, ChildHandle<?> child, ChildDone<?> done) {
        FlowStore.Result raw = done.raw();
        return switch (raw.status()) {
            case COMPLETED -> {
                CheckpointValues.Stored stored = raw.outputContentType() == null
                    ? CheckpointValues.voidResult()
                    : new CheckpointValues.Stored(null, raw.outputContentType(),
                        raw.output() != null ? raw.output() : new byte[0]);
                yield new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 0, stored, null, 0);
            }
            case FAILED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 1,
                CheckpointValues.voidResult(), raw.error(), 0);
            case CANCELLED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 2,
                new CheckpointValues.Stored("CANCELLED", FlowJournal.TEXT,
                    raw.cancelReason() != null ? raw.cancelReason().getBytes(StandardCharsets.UTF_8) : new byte[0]),
                null, 0);
            case TERMINATED -> new NewEntry(position, EventKind.CHILD_DONE, child.runId().toString(), (short) 2,
                new CheckpointValues.Stored("TERMINATED", FlowJournal.TEXT,
                    raw.cancelReason() != null ? raw.cancelReason().getBytes(StandardCharsets.UTF_8) : new byte[0]),
                null, 0);
            default -> throw new IllegalStateException("Non-terminal child status: " + raw.status());
        };
    }

    @SuppressWarnings({"unchecked", "NullAway"})
    <O> RunOutcome<O> decodeChildDone(ChildHandle<O> child, FlowStore.Event event) {
        return switch (event.status()) {
            case 0 -> {
                O value;
                if (CheckpointValues.VOID.equals(event.value().contentType())) {
                    value = null;
                } else {
                    try {
                        value = (O) rt.values().decode("output of child workflow '" + child.workflowName() + "'",
                            event.value(), CheckpointValues.Declared.exact(child.outputType().type()),
                            rt.engineCodecs());
                    } catch (CheckpointException e) {
                        throw flow.abort(e);
                    }
                }
                yield new RunOutcome.Completed<>(value);
            }
            case 1 -> new RunOutcome.Failed<>(event.error() != null
                ? event.error() : new FlowError("unknown", "Child workflow failed", ""));
            case 2 -> {
                String reason = event.value().payload().length == 0
                    ? null
                    : new String(event.value().payload(), StandardCharsets.UTF_8);
                if ("CANCELLED".equals(event.value().valueType())) {
                    yield new RunOutcome.Cancelled<>(reason);
                }
                yield new RunOutcome.Terminated<>(reason);
            }
            default -> throw flow.abort(new NonDeterminismException("Unknown CHILD_DONE status " + event.status()
                + " at position " + event.seq()));
        };
    }

    <O> ChildHandle<O> parseChildHandle(String text, WorkflowDescriptor<?, O> child, int position, String stepName) {
        int sep = text.indexOf('|');
        if (sep <= 0 || sep == text.length() - 1) {
            throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + flow.workflowName()
                + "' has an unreadable ChildHandle for '" + stepName + "' at position " + position + ": '" + text + "'"));
        }
        try {
            UUID childId = UUID.fromString(text.substring(0, sep));
            String businessKey = text.substring(sep + 1);
            return new ChildHandle<>(childId, child, businessKey);
        } catch (IllegalArgumentException e) {
            throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + flow.workflowName()
                + "' has an unreadable ChildHandle for '" + stepName + "' at position " + position + ": '" + text + "'"));
        }
    }
}
