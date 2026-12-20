package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.engine.PostgresProtocol.ClaimedRow;

import org.jspecify.annotations.Nullable;

/**
 * Claims ready tasks for a live worker node in either {@code FIFO} or 64-way sharded {@code SINGULAR} mode.
 *
 * <p>Every state transition is plain Java + standard SQL (zero PL/pgSQL functions):
 * <ul>
 *   <li>{@code FIFO}: 1 auto-commit RTT — verifies node liveness + topic unpaused/ordering, drains cancel-requested
 *       ready rows when needed, locks &amp; activates up to {@code limit} tasks via {@code FOR UPDATE SKIP LOCKED},
 *       and returns inline payload/headers in a single CTE.</li>
 *   <li>{@code SINGULAR}: 1 auto-commit RTT in the common case via leased shards in {@code varde.singular_shard},
 *       falling back to shard lease acquisition/stealing on cold start or expiry, while preserving single-key
 *       exclusivity under {@code READ COMMITTED}.</li>
 * </ul>
 */
final class TaskClaimer {

    /**
     * Single-RTT FIFO claim with fused node-liveness and topic-mode checks.
     */
    static final String SQL_CLAIM_FIFO_WITH_CONTEXT = Sql.load("claim/claim_fifo_with_context");

    /** Fallback FIFO claim body used when another hint observes an ordering switch to FIFO. */
    static final String SQL_CLAIM_FIFO_BODY = Sql.load("claim/claim_fifo_body");

    /**
     * Statement 1 for explicit-tx SINGULAR claim: verifies node liveness + topic state, finds ready
     * shards in wrap-around order from {@code startShard}, and locks up to {@code shardBudget} rows
     * in {@code varde.singular_shard} with {@code FOR UPDATE SKIP LOCKED}.
     */
    static final String SQL_LOCK_SHARDS_WITH_CONTEXT = Sql.load("claim/lock_shards_with_context");

    /** Locks up to {@code shardBudget} ready shards in {@code varde.singular_shard} starting at {@code fromOffset}. */
    static final String SQL_LOCK_SHARDS_RANGE = Sql.load("claim/lock_shards_range");

    /** Leases/renews (and optionally steals ready) SINGULAR shards in {@code varde.singular_shard}. */
    static final String SQL_ACQUIRE_SINGULAR_SHARDS = Sql.load("claim/acquire_singular_shards");

    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN = singularOwnedClaimSql(LaneBlocking.NONE);
    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER =
        singularOwnedClaimSql(LaneBlocking.ON_DEAD_LETTER);
    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED =
        singularOwnedClaimSql(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

    static final String SQL_CLAIM_SINGULAR_BATCH = singularBatchSql(LaneBlocking.NONE);
    static final String SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER =
        singularBatchSql(LaneBlocking.ON_DEAD_LETTER);
    static final String SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER_AND_SUSPENDED =
        singularBatchSql(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

    /** Leases/renews (and optionally steals ready) shards of a FAIR topic; binds like the SINGULAR one. */
    static final String SQL_ACQUIRE_FAIR_SHARDS = Sql.load("claim/acquire_fair_shards");
    /** 1-RTT auto-commit FAIR claim on the shards this node has leased. */
    static final String SQL_CLAIM_FAIR_OWNED_LEAN = Sql.expand(Sql.load("claim/claim_fair_owned_lean"),
        Map.of("pick_and_claim", fairOwnedPickAndClaim("")));

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned CLAIM_FIFO_WITH_CONTEXT = HotPlan.pin(SQL_CLAIM_FIFO_WITH_CONTEXT);
    private static final HotPlan.Pinned CLAIM_FIFO_BODY = HotPlan.pin(SQL_CLAIM_FIFO_BODY);
    private static final HotPlan.Pinned LOCK_SHARDS_WITH_CONTEXT = HotPlan.pin(SQL_LOCK_SHARDS_WITH_CONTEXT);
    private static final HotPlan.Pinned LOCK_SHARDS_RANGE = HotPlan.pin(SQL_LOCK_SHARDS_RANGE);
    private static final HotPlan.Pinned ACQUIRE_SINGULAR_SHARDS = HotPlan.pin(SQL_ACQUIRE_SINGULAR_SHARDS);
    private static final HotPlan.Pinned[] CLAIM_SINGULAR_OWNED_LEAN = new HotPlan.Pinned[] {
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN),
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER),
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED)
    };
    private static final HotPlan.Pinned ACQUIRE_FAIR_SHARDS = HotPlan.pin(SQL_ACQUIRE_FAIR_SHARDS);
    private static final HotPlan.Pinned CLAIM_FAIR_OWNED_LEAN = HotPlan.pin(SQL_CLAIM_FAIR_OWNED_LEAN);
    private static final HotPlan.Pinned[] CLAIM_SINGULAR_BATCH = new HotPlan.Pinned[] {
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH),
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER),
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER_AND_SUSPENDED)
    };

    static final int SHARD_LEASE_SECONDS = 15;
    private static final int MAX_STEAL_ATTEMPTS = 3;

    /** Optional candidate predicates implementing {@link LaneBlocking} with zero overhead when {@code NONE}. */
    static String laneBlockingPredicates(LaneBlocking laneBlocking, String shardExpr) {
        return switch (laneBlocking) {
            case NONE -> "";
            case ON_DEAD_LETTER -> Sql.load("claim/fragment_lane_blocking_on_dead_letter");
            case ON_DEAD_LETTER_AND_SUSPENDED -> Sql.expand(
                Sql.load("claim/fragment_lane_blocking_on_dead_letter_and_suspended"), Map.of("shard", shardExpr));
        };
    }

    /** Binds the {@code topic_id} parameters required by {@link #laneBlockingPredicates(LaneBlocking, String)}. */
    static int bindLaneBlockingPredicateParams(PreparedStatement ps, int idx, int topicId, LaneBlocking laneBlocking)
            throws SQLException {
        return switch (laneBlocking) {
            case NONE -> idx;
            case ON_DEAD_LETTER -> {
                ps.setInt(idx++, topicId);
                yield idx;
            }
            case ON_DEAD_LETTER_AND_SUSPENDED -> {
                ps.setInt(idx++, topicId);
                ps.setInt(idx++, topicId);
                yield idx;
            }
        };
    }

    /**
     * The end of both 1-RTT SINGULAR statements: from the {@code owned}, {@code active_idents},
     * {@code has_waiting}, and optional {@code has_dead}/{@code has_suspended} CTEs to {@code claimed}.
     *
     * <p>Candidates are locked and updated by {@code ctid}, which costs one buffer per row. A row that another
     * transaction updated after this statement's snapshot (a COALESCE push, say) has a newer {@code ctid} that
     * the snapshot cannot see, so whatever that leaves out is found again by primary key. Neither of the
     * {@code _moved} steps reads the table when no row moved.
     */
    static String singularOwnedPickAndClaim(LaneBlocking laneBlocking) {
        return Sql.expand(Sql.load("claim/fragment_singular_owned_pick_and_claim"),
            Map.of("lane_blocking_predicates", laneBlockingPredicates(laneBlocking, "o.lane_shard")));
    }

    /**
     * The end of both 1-RTT FAIR statements, from the {@code owned} CTE to {@code claimed}: the ready keys of each
     * owned shard after the cursor, their running counts, then each key's first tasks up to its limit, lowest load
     * first. {@code activeExclusion} leaves out running tasks the statement itself completes.
     */
    static String fairOwnedPickAndClaim(String activeExclusion) {
        return Sql.expand(Sql.load("claim/fragment_fair_owned_pick_and_claim"),
            Map.of("active_exclusion", activeExclusion));
    }

    /** 1-RTT auto-commit SINGULAR claim on the shards this node has leased. */
    static String singularOwnedClaimSql(LaneBlocking laneBlocking) {
        return Sql.expand(Sql.load("claim/claim_singular_owned_lean"), Map.of(
            "lane_blocking", String.valueOf(laneBlocking.code()),
            "pick_and_claim", singularOwnedPickAndClaim(laneBlocking)));
    }

    /** Explicit-transaction SINGULAR claim on shards locked by a previous statement. */
    private static String singularBatchSql(LaneBlocking laneBlocking) {
        return Sql.expand(Sql.load("claim/claim_singular_batch"), Map.of(
            "lane_blocking", String.valueOf(laneBlocking.code()),
            "lane_blocking_predicates", laneBlockingPredicates(laneBlocking, "ls.shard")));
    }

    private final DbClock clock;
    /**
     * Non-authoritative dispatch hint ({@code topicId -> 0 (FIFO) | 1 (SINGULAR) | 2 (FAIR)}).
     * Every SQL statement verifies {@code varde.topic.ordering} inside the transaction, so a stale
     * or cross-database hint never affects correctness and self-heals on the first mismatched call.
     */
    private final ConcurrentHashMap<Integer, Short> orderingHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> true} when {@code succeeded_retention_days > 0}). */
    private final ConcurrentHashMap<Integer, Boolean> recordSucceededHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> LaneBlocking}) verified by every SINGULAR claim SQL statement. */
    private final ConcurrentHashMap<Integer, LaneBlocking> laneBlockingHint = new ConcurrentHashMap<>();
    /**
     * Per FAIR topic: the fairness key a claim's walk over each shard's ready keys starts after. Moving it past the
     * keys each claim served lets every key have a turn when a shard has more ready keys than one claim looks at.
     * Local and best effort: it only decides which keys a claim considers, never what it may claim.
     */
    private final ConcurrentHashMap<Integer, String> fairCursor = new ConcurrentHashMap<>();
    /** Per-(topic, node) SINGULAR and FAIR shard lease ownership + in-flight same-node serialization masks. */
    private final ConcurrentHashMap<ShardKey, SingularShardLeases> shardLeases = new ConcurrentHashMap<>();

    private record ShardKey(int topicId, long nodeId) {}

    TaskClaimer(DbClock clock) {
        this.clock = clock;
    }

    SingularShardLeases leases(int topicId, long nodeId) {
        return shardLeases.computeIfAbsent(new ShardKey(topicId, nodeId), k -> new SingularShardLeases());
    }

    short orderingHint(int topicId) {
        return orderingHint.getOrDefault(topicId, (short) 0);
    }

    void recordOrderingHint(int topicId, short ordering) {
        orderingHint.put(topicId, ordering);
    }

    String fairCursor(int topicId) {
        return fairCursor.getOrDefault(topicId, "");
    }

    /**
     * Moves the FAIR cursor past the keys a claim from {@code cursor} served: to the last of them in walk order,
     * which is the greatest key at or before the cursor if the walk wrapped around, else the greatest key. When a
     * claim returned no rows because every scanned key was at {@code maxConcurrencyPerKey}, advances past
     * {@code lastScannedKey} so subsequent scans reach the remaining keys on the shard.
     */
    void advanceFairCursor(int topicId, String cursor, List<ClaimedRow> rows, @Nullable String lastScannedKey) {
        if (rows.isEmpty()) {
            if (lastScannedKey != null) {
                fairCursor.put(topicId, lastScannedKey);
            }
            return;
        }
        String after = null;
        String wrapped = null;
        for (ClaimedRow row : rows) {
            String key = row.fairnessKey();
            if (key.compareTo(cursor) > 0) {
                after = after == null || key.compareTo(after) > 0 ? key : after;
            } else {
                wrapped = wrapped == null || key.compareTo(wrapped) > 0 ? key : wrapped;
            }
        }
        String next = wrapped != null ? wrapped : after;
        if (next != null) {
            fairCursor.put(topicId, next);
        }
    }

    boolean recordSucceededHint(int topicId) {
        return recordSucceededHint.getOrDefault(topicId, Boolean.FALSE);
    }

    void recordSucceededHint(int topicId, boolean recordSucceeded) {
        recordSucceededHint.put(topicId, recordSucceeded);
    }

    LaneBlocking laneBlockingHint(int topicId) {
        return laneBlockingHint.getOrDefault(topicId, LaneBlocking.NONE);
    }

    void recordLaneBlockingHint(int topicId, LaneBlocking laneBlocking) {
        laneBlockingHint.put(topicId, laneBlocking);
    }

    static Short[] maskToShardArray(long mask) {
        int n = Long.bitCount(mask);
        Short[] arr = new Short[n];
        long m = mask;
        int i = 0;
        while (m != 0L) {
            int s = Long.numberOfTrailingZeros(m);
            arr[i++] = (short) s;
            m &= m - 1L;
        }
        return arr;
    }

    static int ownedPerShardLimit(int limit, int shardCount) {
        if (shardCount <= 1) {
            return Math.max(limit, limit * 4);
        }
        return Math.max(4, Math.min(limit, (limit * 2 + shardCount - 1) / shardCount));
    }

    static int shardBudget(int remaining) {
        return Math.min(64, Math.max(2, remaining));
    }

    List<ClaimedRow> claim(Connection conn, int topicId, long nodeId, int limit, int startShard)
            throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();
        short hint = orderingHint(topicId);
        if (hint == 1) {
            return claimSingularWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros);
        }
        if (hint == 2) {
            // FAIR claims only run as one auto-committed statement (claimSingularSingleStatement): leased shards
            // stay checked out for exactly that statement, which an explicit transaction would outlive
            return List.of();
        }
        return claimFifoWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros);
    }

    /** True when the (non-authoritative) ordering hint says the topic is FIFO. */
    boolean isFifoHint(int topicId) {
        return orderingHint(topicId) == 0;
    }

    /**
     * Single-statement FIFO claim, safe to run with {@code autoCommit = true}: the whole claim
     * (liveness and topic checks, cancel drain, lock and activate) is one atomic statement.
     *
     * @return the claimed rows, or {@code null} when the topic's actual ordering did not match the hint;
     *     the statement then made no changes, the ordering hint is updated, and the caller must claim again
     */
    @Nullable List<ClaimedRow> claimFifoSingleStatement(
        Connection conn, int topicId, long nodeId, int limit, boolean synchronousCommit
    ) throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        FifoClaim res = runFifoWithContext(conn, topicId, nodeId, limit, clock.offsetMicros(), synchronousCommit);
        if (res.recordSucceeded() != null) {
            recordSucceededHint(topicId, res.recordSucceeded());
        }
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null) {
            recordOrderingHint(topicId, redirectOrdering);
            return null;
        }
        return res.rows();
    }

    private List<ClaimedRow> claimFifoWithContext(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        FifoClaim res = runFifoWithContext(conn, topicId, nodeId, limit, offsetMicros, true);
        if (res.recordSucceeded() != null) {
            recordSucceededHint(topicId, res.recordSucceeded());
        }
        Instant redirectTxNow = res.redirectTxNow();
        Short redirectOrdering = res.redirectOrdering();
        if (redirectOrdering != null && redirectTxNow != null) {
            recordOrderingHint(topicId, redirectOrdering);
            if (redirectOrdering == 2) {
                return List.of();
            }
            return claimSingular(conn, topicId, nodeId, limit, startShard);
        }
        return res.rows();
    }

    private static FifoClaim runFifoWithContext(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
        Instant redirectTxNow = null;
        Short redirectOrdering = null;
        Boolean recordSucceeded = null;

        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_FIFO_WITH_CONTEXT, synchronousCommit)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, nodeId);
            ps.setLong(3, offsetMicros);
            ps.setInt(4, topicId);
            ps.setInt(5, topicId);
            ps.setInt(6, limit);
            ps.setLong(7, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                while (rs.next()) {
                    rs.getLong(1);
                    if (rs.wasNull()) {
                        redirectTxNow = rs.getTimestamp(12).toInstant();
                        short actualOrd = rs.getShort(13);
                        if (actualOrd != 0) {
                            redirectOrdering = actualOrd;
                        }
                        recordSucceeded = rs.getBoolean(14);
                    } else {
                        rows.add(PostgresProtocol.readClaimedRow(rs));
                    }
                }
            }
        }
        rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return new FifoClaim(rows, redirectTxNow, redirectOrdering, recordSucceeded);
    }

    private record FifoClaim(
        List<ClaimedRow> rows,
        @Nullable Instant redirectTxNow,
        @Nullable Short redirectOrdering,
        @Nullable Boolean recordSucceeded
    ) {}

    List<ClaimedRow> claimFifoBody(
        Connection conn,
        int topicId,
        long nodeId,
        int limit
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_FIFO_BODY)) {
            ps.setInt(1, topicId);
            ps.setInt(2, topicId);
            ps.setInt(3, limit);
            ps.setLong(4, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                return PostgresProtocol.readClaimedRows(rs);
            }
        }
    }

    /**
     * Renews this node's leased shards and acquires unleased/expired shards (or steals ready shards
     * from other nodes when {@code steal} is true). Auto-seeds the 64 shard rows if missing.
     */
    long acquireSingularShards(Connection conn, int topicId, long nodeId, boolean steal, int startShard)
            throws SQLException {
        SingularShardLeases l = leases(topicId, nodeId);
        l.renewLock.lock();
        try {
            long offsetMicros = clock.offsetMicros();
            int start = startShard & 63;
            for (int attempt = 0; attempt < 2; attempt++) {
                Short[] shards;
                Long[] epochs;
                int totalShards;
                HotPlan.Pinned acquire = orderingHint(topicId) == 2 ? ACQUIRE_FAIR_SHARDS : ACQUIRE_SINGULAR_SHARDS;
                try (PreparedStatement ps = HotPlan.prepare(conn, acquire)) {
                    ps.setLong(1, offsetMicros);
                    ps.setInt(2, topicId);
                    ps.setLong(3, nodeId);
                    ps.setInt(4, SHARD_LEASE_SECONDS);
                    ps.setArray(5, conn.createArrayOf("bigint", l.trustedEpochs()));
                    ps.setInt(6, topicId);
                    ps.setBoolean(7, steal);
                    ps.setLong(8, nodeId);
                    ps.setInt(9, start);
                    ps.setBoolean(10, steal);
                    ps.setLong(11, nodeId);
                    ps.setInt(12, SHARD_LEASE_SECONDS);
                    ps.setInt(13, topicId);
                    try (ResultSet rs = HotPlan.executeQuery(ps)) {
                        rs.next();
                        shards = readShortArray(rs, 1);
                        epochs = readLongArray(rs, 2);
                        totalShards = rs.getInt(3);
                    }
                }
                if (totalShards < 64 && attempt == 0) {
                    TopicStore.ensureSingularShards(conn, topicId);
                    continue;
                }
                return l.updateOwned(shards, epochs, offsetMicros);
            }
            return 0L;
        } finally {
            l.renewLock.unlock();
        }
    }

    /**
     * Acquires or renews this node's shard leases when due. One thread renews: while the leases are still good,
     * the others go on claiming with them rather than wait here, each holding a pooled connection. They wait
     * only when there is nothing to claim with until the acquisition is done.
     */
    void ensureLeases(Connection conn, int topicId, long nodeId, int startShard, SingularShardLeases l)
            throws SQLException {
        long offsetMicros = clock.offsetMicros();
        if (!l.needsRenew(offsetMicros)) {
            return;
        }
        if (!l.comfortablyLeased(offsetMicros)) {
            l.renewLock.lock();
        } else if (!l.renewLock.tryLock()) {
            return;
        }
        try {
            offsetMicros = clock.offsetMicros();
            if (l.needsRenew(offsetMicros)) {
                acquireSingularShards(conn, topicId, nodeId, l.snapshotOwned() == 0L, startShard);
            }
        } finally {
            l.renewLock.unlock();
        }
    }

    /**
     * Single-statement SINGULAR claim for {@code autoCommit = true} connections using leased rows in
     * {@code varde.singular_shard} ({@code FOR SHARE} + epoch check + same-node {@code busyMask}).
     *
     * @return the claimed rows (possibly empty), or {@code null} when the caller must fall back to
     *     the transactional path (ordering switched to FIFO, or a candidate has {@code cancel_requested_at}
     *     and needs cancel-on-claim drain)
     */
    @Nullable List<ClaimedRow> claimSingularSingleStatement(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        int startShard,
        boolean synchronousCommit
    ) throws SQLException {
        if (limit <= 0) {
            return List.of();
        }
        SingularShardLeases l = leases(topicId, nodeId);
        ensureLeases(conn, topicId, nodeId, startShard, l);
        int initialPick = Math.min(8, Math.max(1, limit));
        long triedMask = 0L;

        SingularShardLeases.Checkout firstCheckout = l.tryCheckoutShards(initialPick);
        if (!firstCheckout.isEmpty()) {
            OwnedClaimRes first = runSingularOwnedClaim(conn, topicId, nodeId, limit, firstCheckout, l, synchronousCommit);
            triedMask |= first.confirmedMask();
            if (first.fallback()) {
                return null;
            }
            if (!first.canClaim() || !first.rows().isEmpty()) {
                return first.rows();
            }
        }

        // Sparse backlog: sweep any remaining free owned shards in one statement
        SingularShardLeases.Checkout remCheckout = l.tryCheckoutAllFree(triedMask);
        if (!remCheckout.isEmpty()) {
            OwnedClaimRes sweep = runSingularOwnedClaim(conn, topicId, nodeId, limit, remCheckout, l, synchronousCommit);
            triedMask |= sweep.confirmedMask();
            if (sweep.fallback()) {
                return null;
            }
            if (!sweep.canClaim() || !sweep.rows().isEmpty()) {
                return sweep.rows();
            }
        }

        // Work-steal if another node holds shards with ready work (or re-acquire evicted and expired shards).
        // Shards fenced before the claim reached them were not searched, so "empty" would be wrong: try again.
        // Back off briefly after an empty steal probe so idle pollers in multi-node clusters do not hammer
        // acquire_*_shards on every empty claim.
        long offsetMicros = clock.offsetMicros();
        if (!l.canSteal(offsetMicros)) {
            return List.of();
        }
        for (int attempt = 0; attempt < MAX_STEAL_ATTEMPTS && l.snapshotOwned() != -1L; attempt++) {
            acquireSingularShards(conn, topicId, nodeId, true, startShard);
            SingularShardLeases.Checkout stolen = l.tryCheckoutAllFree(triedMask);
            if (stolen.isEmpty()) {
                l.recordEmptySteal();
                break;
            }
            OwnedClaimRes afterSteal = runSingularOwnedClaim(
                conn, topicId, nodeId, limit, stolen, l, synchronousCommit);
            triedMask |= afterSteal.confirmedMask();
            if (afterSteal.fallback()) {
                return null;
            }
            if (!afterSteal.canClaim() || !afterSteal.rows().isEmpty()) {
                if (!afterSteal.rows().isEmpty()) {
                    l.clearStealCooldown();
                }
                return afterSteal.rows();
            }
            if (afterSteal.confirmedMask() == stolen.mask()) {
                l.recordEmptySteal();
                break;
            }
        }
        return List.of();
    }

    private record OwnedClaimRes(List<ClaimedRow> rows, boolean canClaim, boolean fallback, long confirmedMask) {}

    /** Binds the parameters of {@link #fairOwnedPickAndClaim} from {@code idx}. */
    static void bindFairPickParams(
        PreparedStatement ps, int idx, int topicId, String cursor, int keysPerShard, int limit, long nodeId
    ) throws SQLException {
        ps.setInt(idx, topicId);
        ps.setString(idx + 1, cursor);
        ps.setInt(idx + 2, keysPerShard);
        ps.setInt(idx + 3, limit);
        ps.setLong(idx + 4, nodeId);
    }

    private OwnedClaimRes runSingularOwnedClaim(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        SingularShardLeases.Checkout checkout,
        SingularShardLeases l,
        boolean synchronousCommit
    ) throws SQLException {
        long confirmedMask = 0L;
        try {
            long offsetMicros = clock.offsetMicros();
            int perShardLimit = ownedPerShardLimit(limit, checkout.shards().length);
            LaneBlocking hint = laneBlockingHint(topicId);

            int hintRetries = 0;
            int fairSaturatedRetries = 0;
            while (hintRetries < 3) {
                List<ClaimedRow> rows = new ArrayList<>();
                long ownedMask = 0L;
                boolean canClaim = false;
                short actualOrdering = -1;
                boolean recordSucceeded = false;
                short actualLaneBlocking = 0;
                String lastScannedKey = null;
                boolean fair = orderingHint(topicId) == 2;
                String cursor = fair ? fairCursor(topicId) : "";

                HotPlan.Pinned statement = fair ? CLAIM_FAIR_OWNED_LEAN : CLAIM_SINGULAR_OWNED_LEAN[hint.code()];
                try (PreparedStatement ps = HotPlan.prepare(conn, statement, synchronousCommit)) {
                    int idx = 1;
                    ps.setLong(idx++, offsetMicros);
                    ps.setLong(idx++, nodeId);
                    ps.setInt(idx++, topicId);
                    ps.setArray(idx++, conn.createArrayOf("smallint", checkout.shards()));
                    ps.setArray(idx++, conn.createArrayOf("bigint", checkout.epochs()));
                    ps.setInt(idx++, topicId);
                    ps.setLong(idx++, nodeId);
                    if (fair) {
                        bindFairPickParams(ps, idx, topicId, cursor, perShardLimit, limit, nodeId);
                    } else {
                        ps.setInt(idx++, topicId);
                        ps.setInt(idx++, topicId);
                        ps.setInt(idx++, topicId);
                        ps.setInt(idx++, topicId);
                        idx = bindLaneBlockingPredicateParams(ps, idx, topicId, hint);
                        ps.setInt(idx++, perShardLimit);
                        ps.setInt(idx++, limit);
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
                                actualLaneBlocking = rs.getShort(16);
                                if (fair) {
                                    lastScannedKey = rs.getString(17);
                                }
                            } else {
                                rows.add(PostgresProtocol.readClaimedRow(rs));
                            }
                        }
                    }
                }

                // The statement finished. Unless it checked ownership below, it says nothing about the leases.
                confirmedMask = checkout.mask();
                recordSucceededHint(topicId, recordSucceeded);
                if (actualOrdering == 0) {
                    recordOrderingHint(topicId, (short) 0);
                    return new OwnedClaimRes(List.of(), canClaim, true, 0L);
                }
                if ((actualOrdering == 1 || actualOrdering == 2) && actualOrdering != (fair ? 2 : 1)) {
                    // The other sharded ordering: both use the same shard leases, so claim again on this checkout
                    recordOrderingHint(topicId, actualOrdering);
                    hintRetries++;
                    continue;
                }
                if (actualOrdering < 1 || !canClaim) {
                    return new OwnedClaimRes(List.of(), false, false, 0L);
                }
                if (!fair && actualLaneBlocking != hint.code()) {
                    LaneBlocking actual = LaneBlocking.fromCode(actualLaneBlocking);
                    recordLaneBlockingHint(topicId, actual);
                    hint = actual;
                    hintRetries++;
                    continue;
                }
                confirmedMask = ownedMask;
                if (fair) {
                    advanceFairCursor(topicId, cursor, rows, lastScannedKey);
                    if (rows.isEmpty() && ownedMask != 0L && lastScannedKey != null
                            && !lastScannedKey.equals(cursor) && fairSaturatedRetries < 4) {
                        // Every scanned key was at maxConcurrencyPerKey; continue past them on this checkout
                        fairSaturatedRetries++;
                        continue;
                    }
                }
                rows.sort(Comparator.comparingLong(ClaimedRow::taskId));
                return new OwnedClaimRes(rows, true, false, ownedMask);
            }
            return new OwnedClaimRes(List.of(), true, false, 0L);
        } finally {
            l.releaseShards(checkout, confirmedMask);
        }
    }

    private List<ClaimedRow> claimSingularWithContext(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        int startShard,
        long offsetMicros
    ) throws SQLException {
        int start = startShard & 63;
        int budget = shardBudget(limit);

        short ordering;
        boolean canClaim;
        Short[] lockedShards;
        int lastOff;
        LaneBlocking laneBlocking;

        try (PreparedStatement ps = HotPlan.prepare(conn, LOCK_SHARDS_WITH_CONTEXT)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, offsetMicros);
            ps.setLong(3, nodeId);
            ps.setInt(4, topicId);
            ps.setInt(5, start);
            ps.setInt(6, topicId);
            ps.setInt(7, topicId);
            ps.setInt(8, budget);
            ps.setLong(9, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                if (!rs.next()) {
                    return List.of();
                }
                ordering = rs.getShort(1);
                canClaim = rs.getBoolean(2);
                lockedShards = readShortArray(rs, 4);
                lastOff = rs.getInt(5);
                laneBlocking = LaneBlocking.fromCode(rs.getShort(6));
            }
        }

        if (!canClaim) {
            return List.of();
        }
        if (ordering == 0) {
            recordOrderingHint(topicId, (short) 0);
            return claimFifoBody(conn, topicId, nodeId, limit);
        }
        if (ordering == 2) {
            recordOrderingHint(topicId, (short) 2);
            return List.of();
        }
        recordLaneBlockingHint(topicId, laneBlocking);
        return claimSingularFromLockedShards(
            conn, topicId, nodeId, limit, start, lockedShards, lastOff, budget, laneBlocking
        );
    }

    List<ClaimedRow> claimSingular(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        int startShard
    ) throws SQLException {
        LaneBlocking laneBlocking = readLaneBlocking(conn, topicId);
        recordLaneBlockingHint(topicId, laneBlocking);
        int start = startShard & 63;
        int budget = shardBudget(limit);
        ShardLockResult first = lockReadyShardsRange(conn, topicId, nodeId, start, 0, budget);
        return claimSingularFromLockedShards(
            conn, topicId, nodeId, limit, start, first.shards(), first.lastOff(), budget, laneBlocking
        );
    }

    private static LaneBlocking readLaneBlocking(Connection conn, int topicId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT lane_blocking FROM varde.topic WHERE id = ?")) {
            ps.setInt(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? LaneBlocking.fromCode(rs.getShort(1)) : LaneBlocking.NONE;
            }
        }
    }

    List<ClaimedRow> claimSingularFromLockedShards(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        int start,
        Short[] initialLockedShards,
        int initialLastOff,
        int initialBudget,
        LaneBlocking laneBlocking
    ) throws SQLException {
        if (initialLockedShards.length == 0) {
            return List.of();
        }

        Short[] lockedShards = initialLockedShards;
        int lastOff = initialLastOff;
        int budget = initialBudget;
        List<ClaimedRow> result = null;

        while (true) {
            int remaining = result == null ? limit : limit - result.size();
            List<ClaimedRow> batch = claimLockedShardsBatch(
                conn, topicId, nodeId, remaining, lockedShards, laneBlocking
            );
            if (!batch.isEmpty()) {
                if (result == null) {
                    if (batch.size() >= limit || lockedShards.length < budget || lastOff >= 63) {
                        batch.sort(Comparator.comparingLong(ClaimedRow::taskId));
                        return batch;
                    }
                    result = new ArrayList<>(batch);
                } else {
                    result.addAll(batch);
                }
            }

            int claimedSoFar = result == null ? 0 : result.size();
            if (claimedSoFar >= limit || lockedShards.length < budget || lastOff >= 63) {
                break;
            }

            int nextOffset = lastOff + 1;
            budget = batch.isEmpty() ? Math.min(64, Math.max(budget * 2, shardBudget(limit - claimedSoFar))) : shardBudget(limit - claimedSoFar);
            ShardLockResult next = lockReadyShardsRange(conn, topicId, nodeId, start, nextOffset, budget);
            if (next.shards().length == 0) {
                break;
            }
            lockedShards = next.shards();
            lastOff = next.lastOff();
        }

        if (result == null || result.isEmpty()) {
            return List.of();
        }
        result.sort(Comparator.comparingLong(ClaimedRow::taskId));
        return result;
    }

    private ShardLockResult lockReadyShardsRange(
        Connection conn,
        int topicId,
        long nodeId,
        int start,
        int fromOffset,
        int budget
    ) throws SQLException {
        try (PreparedStatement ps = HotPlan.prepare(conn, LOCK_SHARDS_RANGE)) {
            ps.setLong(1, clock.offsetMicros());
            ps.setInt(2, fromOffset);
            ps.setInt(3, start);
            ps.setInt(4, topicId);
            ps.setInt(5, topicId);
            ps.setInt(6, budget);
            ps.setLong(7, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                rs.next();
                return new ShardLockResult(readShortArray(rs, 1), rs.getInt(2));
            }
        }
    }

    private static List<ClaimedRow> claimLockedShardsBatch(
        Connection conn,
        int topicId,
        long nodeId,
        int remaining,
        Short[] lockedShards,
        LaneBlocking laneBlocking
    ) throws SQLException {
        int perShardLimit = Math.max(remaining, (remaining * 4 + lockedShards.length - 1) / lockedShards.length);
        try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_SINGULAR_BATCH[laneBlocking.code()])) {
            Array shardsArray = conn.createArrayOf("smallint", lockedShards);
            int idx = 1;
            ps.setInt(idx++, topicId);
            ps.setArray(idx++, shardsArray);
            ps.setInt(idx++, topicId);
            ps.setArray(idx++, shardsArray);
            ps.setInt(idx++, topicId);
            ps.setInt(idx++, topicId);
            idx = bindLaneBlockingPredicateParams(ps, idx, topicId, laneBlocking);
            ps.setInt(idx++, perShardLimit);
            ps.setInt(idx++, topicId);
            ps.setInt(idx++, remaining);
            ps.setLong(idx, nodeId);
            try (ResultSet rs = HotPlan.executeQuery(ps)) {
                return PostgresProtocol.readClaimedRows(rs);
            }
        }
    }

    static Short[] readShortArray(ResultSet rs, int columnIndex) throws SQLException {
        Array arr = rs.getArray(columnIndex);
        if (arr == null) {
            return new Short[0];
        }
        try {
            Object raw = arr.getArray();
            if (raw instanceof Short[] shorts) {
                return shorts;
            }
            Object[] objs = (Object[]) raw;
            Short[] out = new Short[objs.length];
            for (int i = 0; i < objs.length; i++) {
                out[i] = ((Number) objs[i]).shortValue();
            }
            return out;
        } finally {
            arr.free();
        }
    }

    static Long[] readLongArray(ResultSet rs, int columnIndex) throws SQLException {
        Array arr = rs.getArray(columnIndex);
        if (arr == null) {
            return new Long[0];
        }
        try {
            Object raw = arr.getArray();
            if (raw instanceof Long[] longs) {
                return longs;
            }
            Object[] objs = (Object[]) raw;
            Long[] out = new Long[objs.length];
            for (int i = 0; i < objs.length; i++) {
                out[i] = ((Number) objs[i]).longValue();
            }
            return out;
        } finally {
            arr.free();
        }
    }

    @SuppressWarnings("ArrayRecordComponent")
    private record ShardLockResult(Short[] shards, int lastOff) {}
}
