package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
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

    /** Leases/renews (and optionally steals ready) SINGULAR shards in {@code varde.singular_shard}. */
    static final String SQL_ACQUIRE_SINGULAR_SHARDS = acquireShardsSql(
        Sql.load("claim/fragment_singular_runnable_key"), "AND q.lane_shard IS NOT NULL AND q.fairness_key IS NULL");

    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN = singularOwnedClaimSql(LaneBlocking.NONE);
    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER =
        singularOwnedClaimSql(LaneBlocking.ON_DEAD_LETTER);
    static final String SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED =
        singularOwnedClaimSql(LaneBlocking.ON_DEAD_LETTER_AND_SUSPENDED);

    /** Leases/renews (and optionally steals ready) shards of a FAIR topic; binds like the SINGULAR one. */
    static final String SQL_ACQUIRE_FAIR_SHARDS = acquireShardsSql(
        Sql.load("claim/fragment_fair_runnable_key"), "AND q.fairness_key IS NOT NULL");
    /** 1-RTT auto-commit FAIR claim on the shards this node has leased. */
    static final String SQL_CLAIM_FAIR_OWNED_LEAN = Sql.expand(Sql.load("claim/claim_fair_owned_lean"),
        Map.of("pick_and_claim", fairOwnedPickAndClaim("")));

    // The statements as sent: each pinned to its generic plan (see HotPlan).
    private static final HotPlan.Pinned CLAIM_FIFO_WITH_CONTEXT = HotPlan.pin(SQL_CLAIM_FIFO_WITH_CONTEXT);
    private static final HotPlan.Pinned ACQUIRE_SINGULAR_SHARDS = HotPlan.pin(SQL_ACQUIRE_SINGULAR_SHARDS);
    private static final HotPlan.Pinned[] CLAIM_SINGULAR_OWNED_LEAN = new HotPlan.Pinned[] {
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN),
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER),
        HotPlan.pin(SQL_CLAIM_SINGULAR_OWNED_LEAN_ON_DEAD_LETTER_AND_SUSPENDED)
    };
    private static final HotPlan.Pinned ACQUIRE_FAIR_SHARDS = HotPlan.pin(SQL_ACQUIRE_FAIR_SHARDS);
    private static final HotPlan.Pinned CLAIM_FAIR_OWNED_LEAN = HotPlan.pin(SQL_CLAIM_FAIR_OWNED_LEAN);

    static final int SHARD_LEASE_SECONDS = 15;
    private static final int MAX_STEAL_ATTEMPTS = 3;
    /** Runs out only if the ordering is switched during every attempt; the worker then claims again. */
    private static final int MAX_CLAIM_ATTEMPTS = 3;

    /**
     * Both orderings lease shards the same way. They differ in which key makes a shard worth stealing, and in the
     * filter that lets a look for ready rows use the ordering's own partial index.
     */
    private static String acquireShardsSql(String runnableKey, String readyFilter) {
        return Sql.expand(Sql.load("claim/acquire_shards"), Map.of(
            "runnable_key", runnableKey, "ready_filter", readyFilter));
    }

    /** Optional candidate predicates implementing {@link LaneBlocking} with zero overhead when {@code NONE}. */
    static String laneBlockingPredicates(LaneBlocking laneBlocking) {
        return switch (laneBlocking) {
            case NONE -> "";
            case ON_DEAD_LETTER -> Sql.load("claim/fragment_lane_blocking_on_dead_letter");
            case ON_DEAD_LETTER_AND_SUSPENDED -> Sql.load("claim/fragment_lane_blocking_on_dead_letter_and_suspended");
        };
    }

    /** Binds the {@code topic_id} parameters required by {@link #laneBlockingPredicates(LaneBlocking)}. */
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
            Map.of("lane_blocking_predicates", laneBlockingPredicates(laneBlocking)));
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

    /**
     * Claims up to {@code limit} tasks of a topic of any ordering. Each attempt is a claim of its own that commits
     * by itself, so {@code conn} must be in auto-commit mode. An attempt that finds the topic switched between FIFO
     * and a sharded ordering changes nothing and corrects the hint for the next one.
     */
    List<ClaimedRow> claim(
        Connection conn, int topicId, long nodeId, int limit, int startShard, boolean synchronousCommit
    ) throws SQLException {
        for (int attempt = 0; attempt < MAX_CLAIM_ATTEMPTS; attempt++) {
            List<ClaimedRow> rows = isFifoHint(topicId)
                ? claimFifoSingleStatement(conn, topicId, nodeId, limit, synchronousCommit)
                : claimSingularSingleStatement(conn, topicId, nodeId, limit, startShard, synchronousCommit);
            if (rows != null) {
                return rows;
            }
        }
        return List.of();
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

    private static FifoClaim runFifoWithContext(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        long offsetMicros,
        boolean synchronousCommit
    ) throws SQLException {
        List<ClaimedRow> rows = new ArrayList<>();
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
        return new FifoClaim(rows, redirectOrdering, recordSucceeded);
    }

    private record FifoClaim(
        List<ClaimedRow> rows,
        @Nullable Short redirectOrdering,
        @Nullable Boolean recordSucceeded
    ) {}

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
     * <p>It must not run in a transaction: the shards are free for this node's other claims as soon as the
     * statement returns, and an uncommitted claim is invisible to them, so two tasks of one key could run at once.
     *
     * @return the claimed rows (possibly empty), or {@code null} when the topic turned out to be FIFO; nothing
     *     changed then, the ordering hint is updated, and the caller must claim again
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
        requireAutoCommit(conn);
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
        // acquire_shards on every empty claim.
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

    /** Leased shards are only checked out for one statement, so that statement has to be the whole transaction. */
    static void requireAutoCommit(Connection conn) throws SQLException {
        if (!conn.getAutoCommit()) {
            throw new IllegalStateException("claims on leased shards must run in auto-commit mode");
        }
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
}
