package io.github.khopland.varde.flow;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.locks.ReadWriteLock;

import io.github.khopland.varde.Task;
import io.github.khopland.varde.VardeException;

import org.jspecify.annotations.Nullable;


/**
 * The journal of one branch of an activation: the entries it replays, in order, and the fenced writes that record new
 * ones (see {@link FlowStore}). {@link FlowContext} and its collaborators go through it for every entry.
 */
final class FlowJournal {

    static final String TEXT = "text";

    private final FlowContext flow;
    private final WorkflowDefinition<?, ?> def;
    private final FlowRuntime rt;
    private final FlowTestHooks hooks;
    private final Task<?> task;
    private final UUID runId;
    private final FlowStore.Activation activation;
    private final String branchPath;
    private final Map<Integer, FlowStore.Event> entries;
    private final int journalSize;
    private final boolean replayOnly;
    /** Shared by all branches of the activation: read-locked while one commits, see {@link #commit}. */
    private final ReadWriteLock commits;
    private int seq;

    FlowJournal(FlowContext flow, WorkflowDefinition<?, ?> def, FlowRuntime rt, FlowTestHooks hooks, Task<?> task,
                UUID runId, FlowStore.Activation activation, String branchPath, Map<Integer, FlowStore.Event> entries,
                boolean replayOnly, ReadWriteLock commits) {
        this.flow = flow;
        this.def = def;
        this.rt = rt;
        this.hooks = hooks;
        this.task = task;
        this.runId = runId;
        this.activation = activation;
        this.branchPath = branchPath;
        this.entries = entries;
        this.journalSize = entries.keySet().stream().mapToInt(Integer::intValue).max().orElse(0);
        this.replayOnly = replayOnly;
        this.commits = commits;
    }

    String branchPath() {
        return branchPath;
    }

    boolean replayOnly() {
        return replayOnly;
    }

    ReadWriteLock commits() {
        return commits;
    }

    /** Takes the next journal position. */
    int next() {
        return ++seq;
    }

    /** The entry at {@code position} as recorded, unchecked; null if none. */
    FlowStore.@Nullable Event entry(int position) {
        return entries.get(position);
    }

    /** Throws if the workflow returned before replaying every journal entry (code was removed since). */
    void verifyFullyReplayed() {
        if (seq < journalSize) {
            FlowStore.Event next = entries.get(seq + 1);
            String what = next != null ? next.kind().describe(next.name()) : "an entry";
            throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' returned after "
                + seq + " journal entries, but its journal has " + journalSize + " (next: " + what + " at position "
                + (seq + 1) + "). The workflow code no longer makes calls the run already recorded."));
        }
    }

    /** Extra SQL committed with a journal entry. */
    @FunctionalInterface
    interface SqlAction {
        void run(Connection conn) throws SQLException;
    }

    /** The recorded entry at {@code position}, checked against what the code does now; null if none. */
    FlowStore.@Nullable Event recorded(int position, EventKind kind, String name) {
        FlowStore.Event event = peekRecorded(position, kind, name);
        if (event == null && replayOnly) {
            throw flow.abort(ActivationExit.replayStopped());
        }
        return event;
    }

    /** Checks an existing journal entry without stopping replay-only mode when absent. */
    FlowStore.@Nullable Event peekRecorded(int position, EventKind kind, String name) {
        FlowStore.Event event = entries.get(position);
        if (event == null) {
            return null;
        }
        if (event.kind() != kind || !event.name().equals(name)) {
            throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name() + "' recorded "
                + event.kind().describe(event.name()) + " at position " + position + ", but the workflow now makes "
                + kind.describe(name) + " there. Workflow code must make the same calls in the same order on every"
                + " activation; restore the previous order, or let runs started before the change finish first."));
        }
        return event;
    }

    @Nullable Object replay(FlowStore.Event event, CheckpointValues.Declared declared, boolean isVoid) {
        boolean storedVoid = CheckpointValues.VOID.equals(event.value().contentType());
        if (storedVoid != isVoid) {
            throw flow.abort(new NonDeterminismException("Position " + event.seq() + " ("
                + event.kind().describe(event.name())
                + ") of run " + runId + (storedVoid ? " has no result, but the step now returns one"
                : " has a result, but the step now returns none")));
        }
        if (isVoid) {
            return null;
        }
        try {
            return rt.values().decode(event.name(), event.value(), declared, rt.engineCodecs());
        } catch (CheckpointException e) {
            throw flow.abort(e);
        }
    }

    /** A journal entry to record. */
    record NewEntry(int seq, EventKind kind, String name, short status, CheckpointValues.Stored value,
                            @Nullable FlowError error, long durationMs) {
        NewEntry(int seq, EventKind kind, String name, CheckpointValues.Stored value, long durationMs) {
            this(seq, kind, name, (short) 0, value, null, durationMs);
        }
    }

    /** Records a new entry in a fenced transaction, with {@code extra} SQL committed together with it. */
    void record(int position, EventKind kind, String name, CheckpointValues.Stored value, long durationMs,
                        @Nullable SqlAction extra) {
        record(List.of(new NewEntry(position, kind, name, value, durationMs)), extra);
    }

    /** Records new entries in one fenced transaction, with {@code extra} SQL committed together with them. */
    void record(List<NewEntry> entries, @Nullable SqlAction extra) {
        record(branchPath, entries, extra);
    }

    void record(String branch, List<NewEntry> entries, @Nullable SqlAction extra) {
        FlowStore store = rt.flowStore();
        Instant now = rt.now();
        NewEntry first = entries.getFirst();
        try {
            if (extra == null && entries.size() == 1) {
                commit(() -> {
                    if (!store.fencedInsertEvent(runId, activation.activation(), activation.generation(), branch,
                        first.seq(), first.kind(), first.name(), first.status(), first.value(), first.error(),
                        first.durationMs(), now)) {
                        throw flow.abort(fenceLost(first.name()));
                    }
                });
            } else {
                recordInTransaction(branch, entries, extra, now);
            }
        } catch (SQLException e) {
            throw flow.abort(new VardeException("Failed to record " + first.kind().describe(first.name()) + " of run "
                + runId, e));
        }
        progressed();
    }

    void recordInTransaction(String branch, List<NewEntry> entries, @Nullable SqlAction extra, Instant now)
        throws SQLException {
        FlowStore store = rt.flowStore();
        inFencedTransaction(entries.getFirst().name(), now, conn -> {
            if (extra != null) {
                extra.run(conn);
            }
            for (NewEntry entry : entries) {
                store.insertEvent(conn, runId, activation.generation(), branch, entry.seq(), entry.kind(),
                    entry.name(), entry.status(), entry.value(), entry.error(), entry.durationMs(), now);
            }
            return null;
        });
    }

    /** A write that commits journal entries. */
    @FunctionalInterface
    interface JournalWrite {
        void run() throws SQLException;
    }

    /**
     * Commits journal entries unless this branch was abandoned. Once {@link #awaitCommits} returns, nothing an
     * abandoned branch does can reach the journal any more.
     */
    void commit(JournalWrite write) throws SQLException {
        commits.readLock().lock();
        try {
            flow.checkAbandoned();
            write.run();
        } finally {
            commits.readLock().unlock();
        }
    }

    /** Waits for the commits in flight; does not keep the lock, which one of them may need before it can end. */
    @SuppressWarnings("LockNotBeforeTry")
    void awaitCommits() {
        commits.writeLock().lock();
        commits.writeLock().unlock();
    }

    /** After every new entry: the activation made progress, so it may run longer. */
    void progressed() {
        task.extendDeadline(def.options().activationDeadline());
        if (hooks.crashAfterWrite(def.name(), activation.businessKey())) {
            throw flow.abort(ActivationExit.crash());
        }
    }

    CheckpointValues.Stored encode(String name, @Nullable Object value, CheckpointValues.Declared declared) {
        try {
            return rt.values().encode(name, value, declared, rt.engineCodecs());
        } catch (CheckpointException e) {
            throw flow.abort(e);
        }
    }

    FenceLostException fenceLost(String name) {
        return new FenceLostException("Activation " + activation.activation() + " of run " + runId + " of workflow '"
            + def.name() + "' was superseded by a newer activation before it could record '" + name + "'");
    }

    /** Generations after the first are in the key, since each one starts over at position 1. */
    String idempotencyKey(int position) {
        return def.name() + "/" + runId
            + (activation.generation() == 0 ? "" : "/g" + activation.generation())
            + (branchPath.isEmpty() ? "" : "/" + branchPath)
            + "/" + position;
    }

    String childBranchPath(int position, int branchIndex) {
        return branchPath.isEmpty()
            ? position + "/" + branchIndex
            : branchPath + "/" + position + "/" + branchIndex;
    }

    /** Work done in a fenced journal transaction, before it commits. */
    @FunctionalInterface
    interface FencedWork<R extends @Nullable Object, E extends Exception> {
        R run(Connection conn) throws E;
    }

    /**
     * Runs {@code work} in a transaction that first takes the fence: it locks the run, so a newer activation cannot
     * start until this commits. A lost fence ends the activation.
     */
    <R extends @Nullable Object, E extends Exception> R inFencedTransaction(String name, Instant now, FencedWork<R, E> work)
        throws E, SQLException {
        FlowStore store = rt.flowStore();
        try (Connection conn = store.dataSource().getConnection()) {
            boolean autoCommit = conn.getAutoCommit();
            conn.setAutoCommit(false);
            try {
                if (!store.fence(conn, runId, activation.activation(), now)) {
                    throw flow.abort(fenceLost(name));
                }
                R result = work.run(conn);
                commit(conn::commit);
                return result;
            } catch (Throwable t) {
                rollbackQuietly(conn, t);
                throw t;
            } finally {
                FlowStore.restoreAutoCommit(conn, autoCommit);
            }
        }
    }

    int parseIntMarker(FlowStore.Event recorded, String name, int position) {
        try {
            return Integer.parseInt(text(recorded));
        } catch (NumberFormatException e) {
            throw flow.abort(new NonDeterminismException("Run " + runId + " of workflow '" + def.name()
                + "' has an unreadable marker for '" + name + "' at position " + position + ": '"
                + text(recorded) + "'"));
        }
    }

    static CheckpointValues.Stored textValue(Class<?> type, String text) {
        return new CheckpointValues.Stored(type.getName(), TEXT, text.getBytes(StandardCharsets.UTF_8));
    }

    static String text(FlowStore.Event event) {
        return new String(event.value().payload(), StandardCharsets.UTF_8);
    }

    static long elapsedMs(long startedNanos) {
        return (System.nanoTime() - startedNanos) / 1_000_000L;
    }

    static void rollbackQuietly(Connection conn, Throwable primary) {
        try {
            conn.rollback();
        } catch (SQLException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}
