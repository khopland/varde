package io.github.khopland.varde;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.jspecify.annotations.Nullable;

/**
 * Transactional hook invoked inside Varde's retention purge transaction for each non-empty batch of
 * deleted outcomes or expired dead letters, allowing applications to clean up side tables keyed by
 * task id atomically with Varde's own deletes.
 *
 * <p>The {@link Connection} passed to {@link #onPurge} owns the active retention purge transaction:
 * implementations must not commit, roll back, or close it. Throwing any exception rolls back the
 * entire purge batch (both Varde's deletes and any earlier callback writes in that batch), so Varde
 * retries on the next maintenance cycle.
 */
@FunctionalInterface
public interface RetentionPurgeCallback {

    /**
     * Runs application cleanup SQL on the active retention purge {@code connection} for one deleted
     * {@code batch}.
     */
    void onPurge(Connection connection, PurgeBatch batch) throws SQLException;

    /** Which table the purged rows were deleted from. */
    enum Target {
        /** Rows deleted from {@code varde.task_outcome}. */
        OUTCOME,
        /** Rows deleted from {@code varde.dead_letter}. */
        DEAD_LETTER
    }

    /**
     * One non-empty batch of task ids deleted for a single topic (and outcome, when
     * {@link Target#OUTCOME}) inside the current retention purge transaction.
     *
     * @param topic topic name
     * @param target {@link Target#OUTCOME} or {@link Target#DEAD_LETTER}
     * @param outcome deleted outcome kind when {@code target == OUTCOME}, or {@code null} when {@code target == DEAD_LETTER}
     * @param taskIds immutable non-empty list of deleted task ids
     * @param cutoff retention cutoff timestamp used for this delete
     */
    record PurgeBatch(
        String topic,
        Target target,
        VardeAdmin.@Nullable Outcome outcome,
        List<Long> taskIds,
        Instant cutoff
    ) {
        public PurgeBatch {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(target, "target");
            if (target == Target.OUTCOME && outcome == null) {
                throw new IllegalArgumentException("outcome must be non-null when target is OUTCOME");
            }
            if (target == Target.DEAD_LETTER && outcome != null) {
                throw new IllegalArgumentException("outcome must be null when target is DEAD_LETTER");
            }
            taskIds = List.copyOf(Objects.requireNonNull(taskIds, "taskIds"));
            if (taskIds.isEmpty()) {
                throw new IllegalArgumentException("taskIds must not be empty");
            }
            Objects.requireNonNull(cutoff, "cutoff");
        }
    }
}
