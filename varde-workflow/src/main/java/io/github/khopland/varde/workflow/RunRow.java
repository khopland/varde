package io.github.khopland.varde.workflow;

import io.github.khopland.varde.workflow.Values.Stored;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/** A run as its row has it. The activation that works on the run changes it, and saves it with {@link Backend#save}. */
final class RunRow {

    /** A message that still waits in the queue. */
    @SuppressWarnings("ArrayRecordComponent")
    record Waiting(long task, byte[] payload) {}

    final UUID id;
    final String workflow;
    final String key;
    final @Nullable UUID parent;
    final @Nullable String parentWorkflow;
    final int version;
    final @Nullable Instant startsAt;
    Stored input;
    long revision;
    int generation;
    RunStatus status = RunStatus.RUNNING;
    int failures;
    boolean cancelRequested;
    @Nullable String cancelReason;
    @Nullable WorkflowError error;
    @Nullable Stored output;
    List<Waiting> waiting = List.of();
    List<byte[]> parts = List.of(new byte[0]);
    private @Nullable Journal journal;

    RunRow(UUID id, String workflow, String key, @Nullable UUID parent, @Nullable String parentWorkflow, int version,
           @Nullable Instant startsAt, Stored input) {
        this.id = id;
        this.workflow = workflow;
        this.key = key;
        this.parent = parent;
        this.parentWorkflow = parentWorkflow;
        this.version = version;
        this.startsAt = startsAt;
        this.input = input;
    }

    /** Reads the journal the first time. */
    Journal journal() {
        if (journal == null) {
            journal = Journal.read(parts);
        }
        return journal;
    }

    void replaceJournal(Journal replacement) {
        journal = replacement;
    }
}
