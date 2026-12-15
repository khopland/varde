package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Fenced completion, cancellation, filtering, rescheduling, and failure/backoff transitions in plain Java + SQL.
 */
final class TaskCompleter {


    private final DbClock clock;
    private final TaskClaimer claimer;

    TaskCompleter(DbClock clock, TaskClaimer claimer) {
        this.clock = clock;
        this.claimer = claimer;
    }

    int completeBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 1);
    }

    int cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 2);
    }

    private static final String SQL_FINISH_ACTIVE = Sql.load("complete/finish_active");

    static final String SQL_FINISH_ACTIVE_SUCCEEDED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    private static final String SQL_FINISH_ACTIVE_CANCELLED =
        SQL_FINISH_ACTIVE.formatted(BatchSql.track("del", BatchSql.CANCELLED));

    private static final HotPlan.Pinned FINISH_ACTIVE_SUCCEEDED = HotPlan.pin(SQL_FINISH_ACTIVE_SUCCEEDED);
    private static final HotPlan.Pinned FINISH_ACTIVE_CANCELLED = HotPlan.pin(SQL_FINISH_ACTIVE_CANCELLED);

    private int finishActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, short outcomeCode)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        HotPlan.Pinned sql = outcomeCode == 2 ? FINISH_ACTIVE_CANCELLED : FINISH_ACTIVE_SUCCEEDED;
        try (PreparedStatement ps = HotPlan.prepare(conn, sql)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, clock.offsetMicros());
            ps.setShort(5, outcomeCode);
            return HotPlan.executeUpdate(ps);
        }
    }

    static final String SQL_FILTER = Sql.load("complete/filter").formatted(BatchSql.track("del", BatchSql.FILTERED));
    private static final HotPlan.Pinned FILTER = HotPlan.pin(SQL_FILTER);

    int filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FILTER)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(3, conn.createArrayOf("text", reasons));
            ps.setLong(4, nodeId);
            ps.setLong(5, clock.offsetMicros());
            return HotPlan.executeUpdate(ps);
        }
    }

    /**
     * Single-RTT E1 {@code completeAndClaim} for FIFO topics, atomic on its own so it is safe under
     * {@code autoCommit = true}.
     *
     * <p>{@code locked} first locks every still-owned {@code (task_id, claims)} row ({@code node_id} and
     * {@code state = 1} fenced) with {@code FOR UPDATE}. Every write — the completion {@code DELETE}, the
     * {@code task_outcome} inserts, the cancel drain and the next-batch claim — is gated on {@code gate.ok}:
     * all {@code expected} unique tasks are still owned. A fenced batch therefore makes zero changes and
     * reports {@code done_count = 0}, which the caller turns into {@code SQLSTATE_FENCED}. Rows locked by
     * {@code locked} cannot change before the {@code DELETE}, so a passed gate always deletes all of them.
     * The claim additionally requires a live node and an unpaused FIFO topic.
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO = Sql.load("complete/complete_and_claim_fifo").formatted(BatchSql.track("del", BatchSql.SUCCEEDED, "cancelled", BatchSql.CANCELLED));

    /** Single-RTT E1 {@code completeAndClaim} for LIFO topics ({@code priority DESC, task_id DESC}). */
    static final String SQL_COMPLETE_AND_CLAIM_LIFO = Sql.load("complete/complete_and_claim_lifo").formatted(BatchSql.track("del", BatchSql.SUCCEEDED, "cancelled", BatchSql.CANCELLED));

    /**
     * Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics: completes {@code doneTaskIds},
     * verifies node liveness + topic state, and only if all {@code expected} unique tasks completed,
     * acquires transaction advisory locks on ready shards so Statement 2 sees both the completed deletions
     * and every prior shard-lock holder's committed claims in a fresh {@code READ COMMITTED} snapshot.
     */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR = Sql.load("complete/complete_and_lock_shards_singular").formatted(BatchSql.track("del", BatchSql.SUCCEEDED));

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FIFO = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FIFO);
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_LIFO = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_LIFO);
    private static final HotPlan.Pinned COMPLETE_AND_LOCK_SHARDS_SINGULAR = HotPlan.pin(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR);

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0) {
            return claimer.claim(conn, topicId, nodeId, claimLimit, startShard);
        }
        if (claimLimit <= 0) {
            int done = completeBatch(conn, nodeId, doneTaskIds, doneClaims);
            if (done < expected) {
                throw fencedException(expected, done);
            }
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();
        short hint = claimer.orderingHint(topicId);
        if (hint == 1) {
            return completeAndClaimSingular(
                conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, startShard, offsetMicros
            );
        }
        return completeAndClaimUnsharded(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, startShard, offsetMicros, hint == 2
        );
    }

    private List<ClaimedRow> completeAndClaimUnsharded(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros,
        boolean lifo
    ) throws SQLException {
        UnshardedCompleteAndClaim res = runCompleteAndClaimUnsharded(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, offsetMicros, lifo
        );
        Instant txNow = res.txNow();
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null && txNow != null) {
            claimer.recordOrderingHint(topicId, redirectOrdering);
            if (redirectOrdering == 1) {
                return claimer.claimSingular(conn, topicId, res.blockDl(), nodeId, claimLimit, startShard, txNow);
            }
            return redirectOrdering == 2
                ? claimer.claimLifoBody(conn, topicId, nodeId, claimLimit, txNow)
                : claimer.claimFifoBody(conn, topicId, nodeId, claimLimit, txNow);
        }
        return res.rows();
    }

    /**
     * Single-statement FIFO/LIFO E1 {@code completeAndClaim}, safe to run with {@code autoCommit = true}.
     * A fenced batch throws {@code SQLSTATE_FENCED} after the statement made zero changes.
     *
     * @return the next claimed batch, or {@code null} when the batch was completed but the topic's
     *     actual ordering did not match the hint: the ordering hint is updated and the caller must
     *     claim separately
     */
    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        short topicId,
        int claimLimit
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0 || claimLimit <= 0) {
            throw new IllegalArgumentException("single-statement completeAndClaim needs tasks and a claim limit");
        }
        boolean lifo = claimer.orderingHint(topicId) == 2;
        UnshardedCompleteAndClaim res = runCompleteAndClaimUnsharded(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, clock.offsetMicros(), lifo
        );
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            claimer.recordOrderingHint(topicId, redirectOrdering);
            return null;
        }
        return res.rows();
    }

    private static int countUnique(long[] ids) {
        int n = ids.length;
        if (n <= 1) {
            return n;
        }
        // Fast zero-allocation check: claimed batches are already unique and sorted ascending
        boolean strictlyIncreasing = true;
        for (int i = 1; i < n; i++) {
            if (ids[i] <= ids[i - 1]) {
                strictlyIncreasing = false;
                break;
            }
        }
        if (strictlyIncreasing) {
            return n;
        }
        Set<Long> uniqueIds = HashSet.newHashSet(n);
        for (long id : ids) {
            uniqueIds.add(id);
        }
        return uniqueIds.size();
    }

    private static UnshardedCompleteAndClaim runCompleteAndClaimUnsharded(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        long offsetMicros,
        boolean lifo
    ) throws SQLException {
        int doneCount = 0;
        Short ordering = null;
        boolean blockDl = false;
        boolean canClaim = false;
        Instant txNow = null;
        List<ClaimedRow> rows = new ArrayList<>();
        short expectedOrdering = lifo ? (short) 2 : (short) 0;

        try (PreparedStatement ps = HotPlan.prepare(conn, lifo ? COMPLETE_AND_CLAIM_LIFO : COMPLETE_AND_CLAIM_FIFO)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
            ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
            ps.setLong(7, nodeId);
            ps.setLong(8, expected);
            ps.setLong(9, nodeId);
            ps.setShort(10, topicId);
            ps.setInt(11, claimLimit);
            ps.setShort(12, topicId);
            ps.setInt(13, claimLimit);
            ps.setLong(14, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        doneCount = rs.getInt(12);
                        Object ordObj = rs.getObject(13);
                        ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                        blockDl = rs.getBoolean(14);
                        canClaim = rs.getBoolean(15);
                        txNow = rs.getTimestamp(16).toInstant();
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }

        if (doneCount < expected) {
            // The gate failed: the statement deleted, inserted and claimed nothing
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return new UnshardedCompleteAndClaim(List.of(), null, false, txNow);
        }
        if (ordering != expectedOrdering) {
            return new UnshardedCompleteAndClaim(List.of(), ordering, blockDl, txNow);
        }
        rows.sort(lifo
            ? Comparator.comparingLong(ClaimedRow::taskId).reversed()
            : Comparator.comparingLong(ClaimedRow::taskId));
        return new UnshardedCompleteAndClaim(rows, null, blockDl, txNow);
    }

    private record UnshardedCompleteAndClaim(
        List<ClaimedRow> rows,
        @Nullable Short redirectOrdering,
        boolean blockDl,
        @Nullable Instant txNow
    ) {}

    private List<ClaimedRow> completeAndClaimSingular(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        short topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = TaskClaimer.shardBudget(claimLimit);

        int doneCount;
        Short ordering;
        boolean blockDl;
        boolean canClaim;
        Instant txNow;
        Short[] lockedShards;
        int lastOff;

        try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_LOCK_SHARDS_SINGULAR)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setShort(4, topicId);
            ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
            ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
            ps.setLong(7, nodeId);
            ps.setInt(8, expected);
            ps.setInt(9, start);
            ps.setShort(10, topicId);
            ps.setInt(11, TaskClaimer.topicLockBase(topicId));
            ps.setInt(12, budget);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                doneCount = rs.getInt(1);
                Object ordObj = rs.getObject(2);
                ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                blockDl = rs.getBoolean(3);
                canClaim = rs.getBoolean(4);
                txNow = rs.getTimestamp(5).toInstant();
                lockedShards = TaskClaimer.readShortArray(rs, 6);
                lastOff = rs.getInt(7);
            }
        }

        if (doneCount < expected) {
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim || txNow == null) {
            return List.of();
        }
        if (ordering == 0) {
            claimer.recordOrderingHint(topicId, (short) 0);
            return claimer.claimFifoBody(conn, topicId, nodeId, claimLimit, txNow);
        }
        if (ordering == 2) {
            claimer.recordOrderingHint(topicId, (short) 2);
            return claimer.claimLifoBody(conn, topicId, nodeId, claimLimit, txNow);
        }
        return claimer.claimSingularFromLockedShards(
            conn, topicId, blockDl, nodeId, claimLimit, start, txNow, lockedShards, lastOff, budget
        );
    }

    private static SQLException fencedException(int expected, int done) {
        return new SQLException(
            "Fenced completion: expected " + expected + ", completed " + done,
            PostgresProtocol.SQLSTATE_FENCED
        );
    }
}
