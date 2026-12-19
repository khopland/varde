package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.LaneBlocking;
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
        Integer lean = completeBatchLean(conn, nodeId, taskIds, claims);
        return lean != null ? lean : finishActiveBatch(conn, nodeId, taskIds, claims, (short) 1).count();
    }

    /**
     * Completes tasks of one topic. When the topic is known to record succeeded outcomes, the lean statement
     * (which would only find that out and change nothing) is skipped, saving its round trip. The hint never
     * decides what is written: both statements read the retention themselves and correct it.
     */
    int completeBatch(Connection conn, long nodeId, int topicId, long[] taskIds, int[] claims) throws SQLException {
        if (!claimer.recordSucceededHint(topicId)) {
            Integer lean = completeBatchLean(conn, nodeId, taskIds, claims);
            if (lean != null) {
                return lean;
            }
        }
        FinishedTasks finished = finishActiveBatch(conn, nodeId, taskIds, claims, (short) 1);
        Boolean recordSucceeded = finished.recordSucceeded();
        if (recordSucceeded != null) {
            claimer.recordSucceededHint(topicId, recordSucceeded);
        }
        return finished.count();
    }

    /** Completes without writing outcomes; null (and nothing changed) when some topic records succeeded ones. */
    private static @Nullable Integer completeBatchLean(Connection conn, long nodeId, long[] taskIds, int[] claims)
            throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FINISH_ACTIVE_LEAN)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                if (rs.getBoolean(1)) {
                    return rs.getInt(2);
                }
            }
        }
        return null;
    }

    /** Finishes owned active tasks as cancelled; returns the ids it matched (the others were fenced). */
    Set<Long> cancelActiveBatch(Connection conn, long nodeId, long[] taskIds, int[] claims) throws SQLException {
        return finishActiveBatch(conn, nodeId, taskIds, claims, (short) 2).ids();
    }

    /** {@code recordSucceeded} is whether the tasks' topics keep succeeded outcomes; null when none matched. */
    private record FinishedTasks(int count, Set<Long> ids, @Nullable Boolean recordSucceeded) {}

    static final String SQL_FINISH_ACTIVE = Sql.load("complete/finish_active");

    static final String SQL_FINISH_ACTIVE_LEAN = Sql.load("complete/finish_active_lean");

    private static final HotPlan.Pinned FINISH_ACTIVE_LEAN = HotPlan.pin(SQL_FINISH_ACTIVE_LEAN);
    private static final HotPlan.Pinned FINISH_ACTIVE = HotPlan.pin(SQL_FINISH_ACTIVE);

    private FinishedTasks finishActiveBatch(
        Connection conn, long nodeId, long[] taskIds, int[] claims, short outcomeCode
    ) throws SQLException {
        if (taskIds.length == 0) {
            return new FinishedTasks(0, Set.of(), null);
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FINISH_ACTIVE)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setLong(3, nodeId);
            ps.setLong(4, clock.offsetMicros());
            ps.setShort(5, outcomeCode);
            ps.setShort(6, outcomeCode);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return new FinishedTasks(
                    rs.getInt(1), PostgresProtocol.readIdSet(rs, 2), rs.getObject(3, Boolean.class));
            }
        }
    }

    static final String SQL_FINISH_ACTIVE_DETAIL = Sql.load("complete/finish_active_detail");
    private static final HotPlan.Pinned FINISH_ACTIVE_DETAIL = HotPlan.pin(SQL_FINISH_ACTIVE_DETAIL);

    int completeBatchWithDetail(
        Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] details
    ) throws SQLException {
        if (taskIds.length == 0) {
            return 0;
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FINISH_ACTIVE_DETAIL)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(3, conn.createArrayOf("text", details));
            ps.setLong(4, nodeId);
            ps.setLong(5, clock.offsetMicros());
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    static final String SQL_FILTER = Sql.load("complete/filter");
    private static final HotPlan.Pinned FILTER = HotPlan.pin(SQL_FILTER);

    /** Finishes owned active tasks as filtered; returns the ids it matched (the others were fenced). */
    Set<Long> filterBatch(Connection conn, long nodeId, long[] taskIds, int[] claims, @Nullable String[] reasons)
            throws SQLException {
        if (taskIds.length == 0) {
            return Set.of();
        }
        try (PreparedStatement ps = HotPlan.prepare(conn, FILTER)) {
            ps.setArray(1, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(taskIds)));
            ps.setArray(2, conn.createArrayOf("int4", PostgresProtocol.boxInts(claims)));
            ps.setArray(3, conn.createArrayOf("text", reasons));
            ps.setLong(4, nodeId);
            ps.setLong(5, clock.offsetMicros());
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return PostgresProtocol.readIdSet(rs, 1);
            }
        }
    }

    /**
     * Single-RTT E1 {@code completeAndClaim} for FIFO topics (full path: writes {@code task_outcome}).
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO = Sql.load("complete/complete_and_claim_fifo");

    /**
     * Lean single-RTT E1 {@code completeAndClaim} for FIFO topics: omits {@code task_outcome}
     * when succeeded retention is 0.
     */
    static final String SQL_COMPLETE_AND_CLAIM_FIFO_LEAN = Sql.load("complete/complete_and_claim_fifo_lean");

    /**
     * Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics (full path).
     */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR = Sql.load("complete/complete_and_lock_shards_singular");

    /** Lean Statement 1 of 2-RTT {@code completeAndClaim} for SINGULAR topics (no outcomes). */
    static final String SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN =
        Sql.load("complete/complete_and_lock_shards_singular_lean");

    /** 1-RTT auto-commit E1 {@code completeAndClaim} for SINGULAR topics using leased {@code varde.singular_shard} rows. */
    static final String SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN =
        singularOwnedCompleteAndClaimSql(LaneBlocking.NONE);
    static final String SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER =
        singularOwnedCompleteAndClaimSql(LaneBlocking.ON_DEAD_LETTER);
    static final String SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED =
        singularOwnedCompleteAndClaimSql(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FIFO = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FIFO);
    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FIFO_LEAN = HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FIFO_LEAN);
    private static final HotPlan.Pinned COMPLETE_AND_LOCK_SHARDS_SINGULAR = HotPlan.pin(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR);
    private static final HotPlan.Pinned COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN =
        HotPlan.pin(SQL_COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN);
    private static final HotPlan.Pinned[] COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN = new HotPlan.Pinned[] {
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN),
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER),
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED)
    };

    private static String singularOwnedCompleteAndClaimSql(LaneBlocking laneBlocking) {
        return """
            WITH ts AS (
                SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS wall_now
            ),
            ctx AS (
                SELECT
                    t.ordering,
                    t.lane_blocking,
                    (t.succeeded_retention_days > 0) AS record_succeeded,
                    (t.paused_at IS NULL AND EXISTS (
                        SELECT 1 FROM varde.node n
                        WHERE n.id = ?
                          AND n.stopped_at IS NULL
                          AND n.expires_at > (SELECT ts.wall_now FROM ts)
                    )) AS can_claim
                FROM varde.topic t
                WHERE t.id = ?
            ),
            uniq AS (
                SELECT DISTINCT u.id, u.claims
                FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
            ),
            done_locked AS MATERIALIZED (
                SELECT q.ctid AS tid, q.task_id
                FROM uniq u
                JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
                WHERE q.node_id = ?
                  AND q.state   = 1
                ORDER BY q.task_id ASC
                FOR UPDATE OF q
            ),
            gate AS MATERIALIZED (
                SELECT
                    (SELECT count(*)::int FROM done_locked) AS matched,
                    ?::int AS expected,
                    COALESCE((SELECT NOT c.record_succeeded FROM ctx c), false) AS lean_ok
            ),
            del AS (
                DELETE FROM varde.run_queue q
                WHERE (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
                  AND q.ctid = ANY (ARRAY(SELECT dl.tid FROM done_locked dl))
                RETURNING q.task_id
            ),
            -- Rows updated after this statement's snapshot (a cancel request, say) have a ctid it cannot see
            del_moved AS (
                DELETE FROM varde.run_queue q
                WHERE (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
                  AND q.task_id = ANY (ARRAY(
                      SELECT dl.task_id FROM done_locked dl
                      WHERE dl.task_id <> ALL (ARRAY(SELECT d.task_id FROM del d))
                  ))
            ),
            owned AS MATERIALIZED (
                SELECT ss.lane_shard
                FROM unnest(?::smallint[], ?::bigint[]) AS u(shard, epoch)
                JOIN varde.singular_shard ss
                  ON ss.topic_id = ? AND ss.lane_shard = u.shard
                WHERE ss.node_id = ?
                  AND ss.epoch = u.epoch
                  AND ss.lease_until > (SELECT ts.wall_now FROM ts)
                  AND (SELECT g.matched = g.expected AND g.lean_ok FROM gate g)
                  AND COALESCE((SELECT c.can_claim AND c.ordering = 1 AND c.lane_blocking = %d FROM ctx c), false)
                ORDER BY ss.lane_shard ASC
                FOR SHARE OF ss
            ),
            active_idents AS MATERIALIZED (
                SELECT a.identifier
                FROM varde.run_queue a
                WHERE a.topic_id = ?
                  AND a.lane_shard = ANY (ARRAY(SELECT o.lane_shard FROM owned o))
                  AND a.state = 1
                  AND a.lane_shard IS NOT NULL
                  AND NOT EXISTS (SELECT 1 FROM del d WHERE d.task_id = a.task_id)
            ),
            has_waiting AS (
                SELECT EXISTS (
                    SELECT 1 FROM varde.run_queue r
                    WHERE r.topic_id = ?
                      AND r.state = 2
                      AND r.claims > 0
                      AND r.lane_shard IS NOT NULL
                ) AS any_waiting
            ),
            """.formatted(laneBlocking.code()) + TaskClaimer.singularOwnedPickAndClaim(laneBlocking) + """
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id,
                   0::bigint AS owned_mask, false AS can_claim,
                   0::smallint AS actual_ordering, false AS record_succeeded,
                   0::int AS done_count, false AS lean_ok,
                   0::smallint AS actual_lane_blocking
            FROM claimed c
            UNION ALL
            SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
                   NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
                   COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
                   COALESCE((SELECT cx.can_claim FROM ctx cx), false),
                   COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
                   COALESCE((SELECT cx.record_succeeded FROM ctx cx), false),
                   (SELECT g.matched FROM gate g),
                   (SELECT g.lean_ok FROM gate g),
                   COALESCE((SELECT cx.lane_blocking FROM ctx cx), 0::smallint)
            """;
    }

    List<ClaimedRow> completeAndClaim(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int topicId,
        int claimLimit,
        int startShard
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0) {
            return claimer.claim(conn, topicId, nodeId, claimLimit, startShard);
        }
        if (claimLimit <= 0) {
            int done = completeBatch(conn, nodeId, topicId, doneTaskIds, doneClaims);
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
        return completeAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, startShard, offsetMicros
        );
    }

    private List<ClaimedRow> completeAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        int topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, offsetMicros, true
        );
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            claimer.recordOrderingHint(topicId, redirectOrdering);
            return claimer.claimSingular(conn, topicId, nodeId, claimLimit, startShard);
        }
        return res.rows();
    }

    @Nullable List<ClaimedRow> completeAndClaimFifoSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int topicId,
        int claimLimit,
        boolean synchronousCommit
    ) throws SQLException {
        int expected = countUnique(doneTaskIds);
        if (expected == 0 || claimLimit <= 0) {
            throw new IllegalArgumentException("single-statement completeAndClaim needs tasks and a claim limit");
        }
        FifoCompleteAndClaim res = runCompleteAndClaimFifo(
            conn, nodeId, doneTaskIds, doneClaims, expected, topicId, claimLimit, clock.offsetMicros(), synchronousCommit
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

    private FifoCompleteAndClaim runCompleteAndClaimFifo(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        int topicId,
        int claimLimit,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        if (!claimer.recordSucceededHint(topicId)) {
            int doneCount = 0;
            Short ordering = null;
            boolean canClaim = false;
            boolean leanOk = false;
            boolean recordSucceeded = false;
            List<ClaimedRow> rows = new ArrayList<>();

            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_CLAIM_FIFO_LEAN, synchronousCommit)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, nodeId);
                ps.setLong(3, offsetMicros);
                ps.setInt(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setLong(8, expected);
                ps.setLong(9, nodeId);
                ps.setInt(10, topicId);
                ps.setInt(11, claimLimit);
                ps.setLong(12, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    while (rs.next()) {
                        rs.getLong(1);
                        if (rs.wasNull()) {
                            doneCount = rs.getInt(12);
                            Object ordObj = rs.getObject(13);
                            ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                            canClaim = rs.getBoolean(14);
                            leanOk = rs.getBoolean(16);
                            recordSucceeded = rs.getBoolean(17);
                        } else {
                            rows.add(PostgresProtocol.readClaimedRow(rs));
                        }
                    }
                }
            }
            if (recordSucceeded) {
                claimer.recordSucceededHint(topicId, true);
            }
            if (leanOk) {
                if (doneCount < expected) {
                    throw fencedException(expected, doneCount);
                }
                if (ordering == null || !canClaim) {
                    return new FifoCompleteAndClaim(List.of(), null);
                }
                if (ordering != 0) {
                    return new FifoCompleteAndClaim(List.of(), ordering);
                }
                rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
                return new FifoCompleteAndClaim(rows, null);
            }
            // lean_ok was false -> zero changes made; fall through to the full statement
        }

        int doneCount = 0;
        Short ordering = null;
        boolean canClaim = false;
        Boolean recordSucceeded = null;
        List<ClaimedRow> rows = new ArrayList<>();

        try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_CLAIM_FIFO, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setInt(4, topicId);
            ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
            ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
            ps.setLong(7, nodeId);
            ps.setLong(8, expected);
            ps.setLong(9, nodeId);
            ps.setInt(10, topicId);
            ps.setInt(11, claimLimit);
            ps.setLong(12, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        doneCount = rs.getInt(12);
                        Object ordObj = rs.getObject(13);
                        ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                        canClaim = rs.getBoolean(14);
                        Object rsObj = rs.getObject(16);
                        recordSucceeded = rsObj == null ? null : (Boolean) rsObj;
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        if (recordSucceeded != null) {
            claimer.recordSucceededHint(topicId, recordSucceeded);
        }

        if (doneCount < expected) {
            // The gate failed: the statement deleted, inserted and claimed nothing
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim) {
            return new FifoCompleteAndClaim(List.of(), null);
        }
        if (ordering != 0) {
            return new FifoCompleteAndClaim(List.of(), ordering);
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoCompleteAndClaim(rows, null);
    }

    private record FifoCompleteAndClaim(
        List<ClaimedRow> rows,
        @Nullable Short redirectOrdering
    ) {}

    @Nullable List<ClaimedRow> completeAndClaimSingularSingleStatement(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int topicId,
        int claimLimit,
        int startShard,
        boolean synchronousCommit
    ) throws SQLException {
        if (doneTaskIds.length == 0) {
            return claimer.claimSingularSingleStatement(
                conn, topicId, nodeId, claimLimit, startShard, synchronousCommit);
        }
        int expected = countUnique(doneTaskIds);
        TaskClaimer.ShardLeases l = claimer.leases(topicId, nodeId);
        claimer.ensureLeases(conn, topicId, nodeId, startShard, l);

        int pickCount = claimLimit <= 0 ? 0 : Math.min(8, Math.max(1, claimLimit));
        TaskClaimer.ShardCheckout checkout = pickCount > 0
            ? l.tryCheckoutShards(pickCount)
            : TaskClaimer.ShardCheckout.EMPTY;
        long confirmedMask = 0L;
        boolean reclaimAfterHintUpdate = false;
        try {
            long offsetMicros = clock.offsetMicros();
            int perShardLimit = TaskClaimer.ownedPerShardLimit(Math.max(1, claimLimit), checkout.shards().length);
            LaneBlocking hint = claimer.laneBlockingHint(topicId);

            List<ClaimedRow> rows = new ArrayList<>();
            long ownedMask = 0L;
            boolean canClaim = false;
            short actualOrdering = -1;
            boolean recordSucceeded = false;
            int doneCount = 0;
            boolean leanOk = false;
            short actualLaneBlocking = 0;

            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN[hint.code()], synchronousCommit)) {
                int idx = 1;
                ps.setLong(idx++, offsetMicros);
                ps.setLong(idx++, nodeId);
                ps.setInt(idx++, topicId);
                ps.setArray(idx++, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(idx++, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(idx++, nodeId);
                ps.setInt(idx++, expected);
                ps.setArray(idx++, conn.createArrayOf("smallint", checkout.shards()));
                ps.setArray(idx++, conn.createArrayOf("bigint", checkout.epochs()));
                ps.setInt(idx++, topicId);
                ps.setLong(idx++, nodeId);
                ps.setInt(idx++, topicId);
                ps.setInt(idx++, topicId);
                ps.setInt(idx++, topicId);
                ps.setInt(idx++, topicId);
                idx = TaskClaimer.bindLaneBlockingPredicateParams(ps, idx, topicId, hint);
                ps.setInt(idx++, perShardLimit);
                ps.setInt(idx++, Math.max(0, claimLimit));
                ps.setLong(idx, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    while (rs.next()) {
                        rs.getLong(1);
                        if (rs.wasNull()) {
                            ownedMask = rs.getLong(12);
                            canClaim = rs.getBoolean(13);
                            actualOrdering = rs.getShort(14);
                            recordSucceeded = rs.getBoolean(15);
                            doneCount = rs.getInt(16);
                            leanOk = rs.getBoolean(17);
                            actualLaneBlocking = rs.getShort(18);
                        } else {
                            rows.add(PostgresProtocol.readClaimedRow(rs));
                        }
                    }
                }
            }

            // The statement finished. Unless it checked ownership below, it says nothing about the leases.
            confirmedMask = checkout.mask();
            claimer.recordSucceededHint(topicId, recordSucceeded);
            if (actualOrdering == 0 || actualOrdering == 1) {
                claimer.recordOrderingHint(topicId, actualOrdering);
            }
            if (actualOrdering == 1) {
                claimer.recordLaneBlockingHint(topicId, LaneBlocking.fromCode(actualLaneBlocking));
            }
            if (doneCount < expected) {
                throw fencedException(expected, doneCount);
            }
            if (!leanOk) {
                // Zero writes occurred; caller falls back to transactional completeAndClaim
                return null;
            }
            if (canClaim && actualOrdering == 1) {
                if (actualLaneBlocking != hint.code()) {
                    // Done tasks were committed, but owned was gated out due to stale laneBlocking hint.
                    // Release this checkout intact and claim with the healed hint below.
                    reclaimAfterHintUpdate = claimLimit > 0;
                } else {
                    confirmedMask = ownedMask;
                }
            }
            if (!reclaimAfterHintUpdate) {
                rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
                return rows;
            }
        } finally {
            l.releaseShards(checkout, confirmedMask);
        }
        return claimer.claimSingularSingleStatement(
            conn, topicId, nodeId, claimLimit, startShard, synchronousCommit);
    }

    private List<ClaimedRow> completeAndClaimSingular(
        Connection conn,
        long nodeId,
        long[] doneTaskIds,
        int[] doneClaims,
        int expected,
        int topicId,
        int claimLimit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = TaskClaimer.shardBudget(claimLimit);

        int doneCount = 0;
        Short ordering = null;
        boolean canClaim = false;
        Short[] lockedShards = new Short[0];
        int lastOff = -1;
        boolean completed = false;
        LaneBlocking laneBlocking = LaneBlocking.NONE;

        if (!claimer.recordSucceededHint(topicId)) {
            boolean leanOk;
            boolean recordSucceeded;
            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_LOCK_SHARDS_SINGULAR_LEAN)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setLong(3, nodeId);
                ps.setInt(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setInt(8, expected);
                ps.setInt(9, start);
                ps.setInt(10, topicId);
                ps.setInt(11, topicId);
                ps.setInt(12, budget);
                ps.setLong(13, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    doneCount = rs.getInt(1);
                    Object ordObj = rs.getObject(2);
                    ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                    canClaim = rs.getBoolean(3);
                    lockedShards = TaskClaimer.readShortArray(rs, 5);
                    lastOff = rs.getInt(6);
                    leanOk = rs.getBoolean(7);
                    recordSucceeded = rs.getBoolean(8);
                    laneBlocking = LaneBlocking.fromCode(rs.getShort(9));
                }
            }
            if (recordSucceeded) {
                claimer.recordSucceededHint(topicId, true);
            }
            completed = leanOk;
        }

        if (!completed) {
            try (PreparedStatement ps = HotPlan.prepare(conn, COMPLETE_AND_LOCK_SHARDS_SINGULAR)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setLong(3, nodeId);
                ps.setInt(4, topicId);
                ps.setArray(5, conn.createArrayOf("bigint", PostgresProtocol.boxLongs(doneTaskIds)));
                ps.setArray(6, conn.createArrayOf("int4", PostgresProtocol.boxInts(doneClaims)));
                ps.setLong(7, nodeId);
                ps.setInt(8, expected);
                ps.setInt(9, start);
                ps.setInt(10, topicId);
                ps.setInt(11, topicId);
                ps.setInt(12, budget);
                ps.setLong(13, nodeId);
                try (ResultSet rs = HotPlan.executeQuery(ps)) {
                    rs.next();
                    doneCount = rs.getInt(1);
                    Object ordObj = rs.getObject(2);
                    ordering = ordObj == null ? null : ((Number) ordObj).shortValue();
                    canClaim = rs.getBoolean(3);
                    lockedShards = TaskClaimer.readShortArray(rs, 5);
                    lastOff = rs.getInt(6);
                    claimer.recordSucceededHint(topicId, rs.getBoolean(7));
                    laneBlocking = LaneBlocking.fromCode(rs.getShort(8));
                }
            }
        }

        if (doneCount < expected) {
            throw fencedException(expected, doneCount);
        }
        if (ordering == null || !canClaim) {
            return List.of();
        }
        if (ordering == 0) {
            claimer.recordOrderingHint(topicId, (short) 0);
            return claimer.claimFifoBody(conn, topicId, nodeId, claimLimit);
        }
        claimer.recordLaneBlockingHint(topicId, laneBlocking);
        return claimer.claimSingularFromLockedShards(
            conn, topicId, nodeId, claimLimit, start, lockedShards, lastOff, budget, laneBlocking
        );
    }

    private static SQLException fencedException(int expected, int done) {
        return new SQLException(
            "Fenced completion: expected " + expected + ", completed " + done,
            PostgresProtocol.SQLSTATE_FENCED
        );
    }
}
