package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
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

    /** 1-RTT auto-commit E1 {@code completeAndClaim} for FAIR topics using leased {@code varde.singular_shard} rows. */
    static final String SQL_COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN = Sql.expand(
        Sql.load("complete/complete_and_claim_fair_owned_lean"),
        Map.of("pick_and_claim", TaskClaimer.fairOwnedPickAndClaim(
            "AND NOT EXISTS (SELECT 1 FROM del d WHERE d.task_id = a.task_id)")));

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

    private static final HotPlan.Pinned COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN =
        HotPlan.pin(SQL_COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN);

    private static String singularOwnedCompleteAndClaimSql(LaneBlocking laneBlocking) {
        return Sql.expand(Sql.load("complete/complete_and_claim_singular_owned_lean"), Map.of(
            "lane_blocking", String.valueOf(laneBlocking.code()),
            "pick_and_claim", TaskClaimer.singularOwnedPickAndClaim(laneBlocking)));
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
        if (hint == 2) {
            // FAIR claims only run auto-committed (see TaskClaimer#claim): complete here, claim in the worker loop
            int done = completeBatch(conn, nodeId, topicId, doneTaskIds, doneClaims);
            if (done < expected) {
                throw fencedException(expected, done);
            }
            return List.of();
        }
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
            if (redirectOrdering == 2) {
                return List.of();
            }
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
        SingularShardLeases l = claimer.leases(topicId, nodeId);
        claimer.ensureLeases(conn, topicId, nodeId, startShard, l);

        int pickCount = claimLimit <= 0 ? 0 : Math.min(8, Math.max(1, claimLimit));
        SingularShardLeases.Checkout checkout = pickCount > 0
            ? l.tryCheckoutShards(pickCount)
            : SingularShardLeases.Checkout.EMPTY;
        long confirmedMask = 0L;
        boolean reclaimAfterHintUpdate = false;
        try {
            long offsetMicros = clock.offsetMicros();
            int perShardLimit = TaskClaimer.ownedPerShardLimit(Math.max(1, claimLimit), checkout.shards().length);
            LaneBlocking hint = claimer.laneBlockingHint(topicId);
            boolean fair = claimer.orderingHint(topicId) == 2;
            String cursor = fair ? claimer.fairCursor(topicId) : "";

            List<ClaimedRow> rows = new ArrayList<>();
            long ownedMask = 0L;
            boolean canClaim = false;
            short actualOrdering = -1;
            boolean recordSucceeded = false;
            int doneCount = 0;
            boolean leanOk = false;
            short actualLaneBlocking = 0;
            String lastScannedKey = null;

            HotPlan.Pinned statement = fair
                ? COMPLETE_AND_CLAIM_FAIR_OWNED_LEAN
                : COMPLETE_AND_CLAIM_SINGULAR_OWNED_LEAN[hint.code()];
            try (PreparedStatement ps = HotPlan.prepare(conn, statement, synchronousCommit)) {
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
                if (fair) {
                    TaskClaimer.bindFairPickParams(
                        ps, idx, topicId, cursor, perShardLimit, Math.max(0, claimLimit), nodeId);
                } else {
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    idx = TaskClaimer.bindLaneBlockingPredicateParams(ps, idx, topicId, hint);
                    ps.setInt(idx++, perShardLimit);
                    ps.setInt(idx++, Math.max(0, claimLimit));
                    ps.setLong(idx, nodeId);
                }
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
                            if (fair) {
                                lastScannedKey = rs.getString(19);
                            }
                        } else {
                            rows.add(PostgresProtocol.readClaimedRow(rs));
                        }
                    }
                }
            }

            // The statement finished. Unless it checked ownership below, it says nothing about the leases.
            confirmedMask = checkout.mask();
            claimer.recordSucceededHint(topicId, recordSucceeded);
            if (actualOrdering >= 0 && actualOrdering <= 2) {
                claimer.recordOrderingHint(topicId, actualOrdering);
            }
            if (!fair && actualOrdering == 1) {
                claimer.recordLaneBlockingHint(topicId, LaneBlocking.fromCode(actualLaneBlocking));
            }
            if (doneCount < expected) {
                throw fencedException(expected, doneCount);
            }
            if (!leanOk) {
                // Zero writes occurred; caller falls back to transactional completeAndClaim
                return null;
            }
            if (canClaim && actualOrdering == (fair ? 1 : 2) && claimLimit > 0) {
                // Done tasks were committed; the topic is the other sharded ordering, so claim with that one
                reclaimAfterHintUpdate = true;
            } else if (canClaim && fair && actualOrdering == 2) {
                confirmedMask = ownedMask;
                claimer.advanceFairCursor(topicId, cursor, rows, lastScannedKey);
            } else if (canClaim && !fair && actualOrdering == 1) {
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
        if (ordering == 2) {
            claimer.recordOrderingHint(topicId, (short) 2);
            return List.of();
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
