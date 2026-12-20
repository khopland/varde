package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import io.github.khopland.varde.BatchInfo;

import org.jspecify.annotations.Nullable;

/**
 * Fan-in batches ({@code varde.task_batch}). Members carry their batch in {@code run_queue.batch_id} (and in system
 * metadata, so the worker knows without asking); every terminal outcome of a member moves it out of
 * {@code pending_count} in the transaction that records the outcome. A sealed batch with nothing pending completes in
 * {@link #completeReady}, the only place an {@code onComplete} task is pushed.
 *
 * <p>Nothing here runs for tasks outside batches.
 */
final class BatchStore {

    static final String SQL_CREATE = Sql.load("batch/create");
    static final String SQL_SEAL = Sql.load("batch/seal");
    static final String SQL_COMPLETE_READY = Sql.load("batch/complete_ready");
    static final String SQL_APPLY_DELTAS = Sql.load("batch/apply_deltas");
    static final String SQL_FIND_READY = Sql.load("batch/find_ready");
    static final String SQL_CANCEL_MARK = Sql.load("batch/cancel_mark");
    static final String SQL_CANCEL_MEMBERS_TARGET = Sql.load("batch/cancel_members_target");
    static final String SQL_PRUNE_FINISHED = Sql.load("batch/prune_finished");
    static final String SQL_GET = Sql.load("batch/get");
    static final String SQL_LIST = Sql.load("batch/list");
    static final String SQL_PUSH_TARGET_STATE = Sql.load("batch/push_target_state");

    private final DbClock clock;

    BatchStore(DbClock clock) {
        this.clock = clock;
    }

    /** Creates an open batch and returns its id. {@code onComplete} is null for a batch that pushes nothing. */
    long create(Connection conn, String name, @Nullable OnComplete onComplete) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_CREATE)) {
            ps.setString(1, name);
            if (onComplete != null) {
                ps.setInt(2, onComplete.topicId());
                ps.setString(3, onComplete.identifier());
                ps.setString(4, onComplete.contentType());
                if (onComplete.payload() != null) {
                    ps.setBytes(5, onComplete.payload());
                } else {
                    ps.setNull(5, Types.BINARY);
                }
                if (onComplete.headersJson() != null) {
                    ps.setString(6, onComplete.headersJson());
                } else {
                    ps.setNull(6, Types.VARCHAR);
                }
            } else {
                ps.setNull(2, Types.INTEGER);
                ps.setNull(3, Types.VARCHAR);
                ps.setNull(4, Types.VARCHAR);
                ps.setNull(5, Types.BINARY);
                ps.setNull(6, Types.VARCHAR);
            }
            ps.setLong(7, clock.offsetMicros());
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    /**
     * Seals an open batch, completing it at once when nothing is pending. Returns the topics to wake (the
     * {@code onComplete} task's) when it sealed the batch, or null when the batch was not open.
     *
     * @throws IllegalArgumentException if there is no such batch
     */
    @Nullable Set<Integer> seal(Connection conn, long batchId) throws SQLException {
        Integer pending = null;
        try (PreparedStatement ps = conn.prepareStatement(SQL_SEAL)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setLong(2, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    pending = rs.getInt(1);
                }
            }
        }
        if (pending == null) {
            if (state(conn, batchId) == null) {
                throw new IllegalArgumentException("Batch " + batchId + " does not exist");
            }
            return null;
        }
        return pending == 0 ? completeReady(conn, List.of(batchId)) : Set.of();
    }

    /**
     * Completes each of {@code batchIds} that is sealed with nothing pending, pushing its {@code onComplete} task in
     * the same statement. Idempotent: a batch that already completed is skipped. Returns the topics to wake.
     */
    Set<Integer> completeReady(Connection conn, Collection<Long> batchIds) throws SQLException {
        return completeReadyCounted(conn, batchIds).wokenTopics();
    }

    /** Same as {@link #completeReady}, also returning how many batches actually transitioned to completed. */
    Completed completeReadyCounted(Connection conn, Collection<Long> batchIds) throws SQLException {
        if (batchIds.isEmpty()) {
            return new Completed(0, Set.of());
        }
        try (PreparedStatement ps = conn.prepareStatement(SQL_COMPLETE_READY)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setArray(2, conn.createArrayOf("bigint", batchIds.toArray(Long[]::new)));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                int completed = rs.getInt(1);
                Set<Integer> woken = new LinkedHashSet<>();
                for (Long id : TaskClaimer.readLongArray(rs, 2)) {
                    woken.add(id.intValue());
                }
                return new Completed(completed, woken);
            }
        }
    }

    /** Result of {@link #completeReadyCounted}: how many batches completed and which onComplete topics to wake. */
    record Completed(int count, Set<Integer> wokenTopics) {}

    /** {@link #completeReady} for the ids in a {@code ready_batches} column; nothing when it is empty. */
    Set<Integer> completeReady(Connection conn, ResultSet rs, int readyColumn) throws SQLException {
        Long[] ready = TaskClaimer.readLongArray(rs, readyColumn);
        return ready.length == 0 ? Set.of() : completeReady(conn, List.of(ready));
    }

    /**
     * Moves finished members out of {@code pending_count} into their outcome counters ({@code deltas} by batch id),
     * then completes the batches that became ready, all on {@code conn}. Returns the topics to wake.
     */
    Set<Integer> applyDeltas(Connection conn, Map<Long, Delta> deltas) throws SQLException {
        if (deltas.isEmpty()) {
            return Set.of();
        }
        int n = deltas.size();
        Long[] ids = new Long[n];
        Integer[] succeeded = new Integer[n];
        Integer[] dead = new Integer[n];
        Integer[] cancelled = new Integer[n];
        Integer[] filtered = new Integer[n];
        int i = 0;
        for (Map.Entry<Long, Delta> e : deltas.entrySet()) {
            ids[i] = e.getKey();
            succeeded[i] = e.getValue().succeeded;
            dead[i] = e.getValue().dead;
            cancelled[i] = e.getValue().cancelled;
            filtered[i] = e.getValue().filtered;
            i++;
        }
        Long[] ready;
        try (PreparedStatement ps = conn.prepareStatement(SQL_APPLY_DELTAS)) {
            ps.setArray(1, conn.createArrayOf("bigint", ids));
            ps.setArray(2, conn.createArrayOf("int4", succeeded));
            ps.setArray(3, conn.createArrayOf("int4", dead));
            ps.setArray(4, conn.createArrayOf("int4", cancelled));
            ps.setArray(5, conn.createArrayOf("int4", filtered));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                ready = TaskClaimer.readLongArray(rs, 1);
            }
        }
        return ready.length == 0 ? Set.of() : completeReady(conn, List.of(ready));
    }

    /** Sealed batches with nothing pending that have not completed (a node stopped in between), at most {@code limit}. */
    List<Long> findReady(Connection conn, int limit) throws SQLException {
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(SQL_FIND_READY)) {
            ps.setInt(1, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
            }
        }
        return ids;
    }

    /** Marks an open or sealed batch cancelled; false when it had completed, was cancelled, or does not exist. */
    boolean markCancelled(Connection conn, long batchId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_CANCEL_MARK)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setLong(2, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    /** Deletes up to {@code limit} batches that completed or were cancelled more than {@code retention} ago. */
    int pruneFinished(Connection conn, Duration retention, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_PRUNE_FINISHED)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setLong(2, PushPath.durationToMicros(retention));
            ps.setInt(3, limit);
            return ps.executeUpdate();
        }
    }

    Optional<BatchInfo> get(Connection conn, long batchId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_GET)) {
            ps.setLong(1, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(readInfo(rs)) : Optional.empty();
            }
        }
    }

    /** Batches newest first, below {@code beforeId} when given; only open and sealed ones when {@code runningOnly}. */
    List<BatchInfo> list(Connection conn, boolean runningOnly, @Nullable Long beforeId, int limit) throws SQLException {
        List<BatchInfo> out = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(SQL_LIST)) {
            ps.setBoolean(1, runningOnly);
            if (beforeId != null) {
                ps.setLong(2, beforeId);
                ps.setLong(3, beforeId);
            } else {
                ps.setNull(2, Types.BIGINT);
                ps.setNull(3, Types.BIGINT);
            }
            ps.setInt(4, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(readInfo(rs));
                }
            }
        }
        return out;
    }

    /** The batch's state code, or null when it does not exist. */
    static @Nullable Short state(Connection conn, long batchId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_PUSH_TARGET_STATE)) {
            ps.setLong(1, batchId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getShort(1) : null;
            }
        }
    }

    private static BatchInfo readInfo(ResultSet rs) throws SQLException {
        Timestamp sealed = rs.getTimestamp(14);
        Timestamp completed = rs.getTimestamp(15);
        return new BatchInfo(
            rs.getLong(1),
            rs.getString(2),
            BatchInfo.State.fromCode(rs.getShort(3)),
            rs.getInt(4),
            rs.getInt(5),
            rs.getInt(6),
            rs.getInt(7),
            rs.getInt(8),
            rs.getInt(9),
            rs.getInt(10),
            rs.getString(11),
            rs.getString(12),
            rs.getTimestamp(13).toInstant(),
            sealed != null ? sealed.toInstant() : null,
            completed != null ? completed.toInstant() : null
        );
    }

    /** The encoded {@code onComplete} task of a batch. */
    @SuppressWarnings("ArrayRecordComponent")
    record OnComplete(
        int topicId,
        String identifier,
        String contentType,
        byte @Nullable [] payload,
        @Nullable String headersJson
    ) {}

    /** How many members of one batch ended each way in one completion transaction. */
    static final class Delta {
        int succeeded;
        int dead;
        int cancelled;
        int filtered;
    }
}
