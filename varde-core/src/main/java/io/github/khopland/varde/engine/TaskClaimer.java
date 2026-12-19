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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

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
    private static final HotPlan.Pinned[] CLAIM_SINGULAR_BATCH = new HotPlan.Pinned[] {
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH),
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER),
        HotPlan.pin(SQL_CLAIM_SINGULAR_BATCH_ON_DEAD_LETTER_AND_SUSPENDED)
    };

    static final int SHARD_LEASE_SECONDS = 15;
    private static final long SHARD_RENEW_INTERVAL_NANOS = 5_000_000_000L;
    private static final int MAX_STEAL_ATTEMPTS = 3;

    /** Optional candidate predicates implementing {@link LaneBlocking} with zero overhead when {@code NONE}. */
    static String laneBlockingPredicates(LaneBlocking laneBlocking, String shardExpr) {
        return switch (laneBlocking) {
            case NONE -> "";
            case ON_DEAD_LETTER -> """
                          AND NOT EXISTS (
                              SELECT 1 FROM varde.dead_letter d
                              WHERE d.topic_id = ?
                                AND d.identifier = q.identifier
                          )
                """;
            case ON_DEAD_LETTER_AND_SUSPENDED -> """
                          AND NOT EXISTS (
                              SELECT 1 FROM varde.dead_letter d
                              WHERE d.topic_id = ?
                                AND d.identifier = q.identifier
                          )
                          AND NOT EXISTS (
                              SELECT 1 FROM varde.run_queue s
                              WHERE s.topic_id = ?
                                AND s.lane_shard = %s
                                AND s.state = 3
                                AND s.lane_shard IS NOT NULL
                                AND s.identifier = q.identifier
                          )
                """.formatted(shardExpr);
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
        return """
            shard_candidates AS MATERIALIZED (
                SELECT sc.tid, sc.task_id, sc.identifier, sc.priority
                FROM owned o
                CROSS JOIN LATERAL (
                    SELECT q.ctid AS tid, q.task_id, q.identifier, q.priority
                    FROM varde.run_queue q
                    WHERE q.topic_id = ?
                      AND q.lane_shard = o.lane_shard
                      AND q.state = 0
                      AND q.lane_shard IS NOT NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM active_idents ai WHERE ai.identifier = q.identifier
                      )
                      AND (
                          NOT (SELECT hw.any_waiting FROM has_waiting hw)
                          OR NOT EXISTS (
                              SELECT 1 FROM varde.run_queue r
                              WHERE r.topic_id = ?
                                AND r.identifier = q.identifier
                                AND r.state = 2
                                AND r.claims > 0
                                AND r.lane_shard IS NOT NULL
                                AND (r.priority > q.priority
                                     OR (r.priority = q.priority AND r.task_id < q.task_id))
                          )
                      )
            """ + laneBlockingPredicates(laneBlocking, "o.lane_shard") + """
                    ORDER BY q.priority DESC, q.task_id ASC
                    LIMIT ?
                ) sc
            ),
            heads AS MATERIALIZED (
                SELECT DISTINCT ON (sc.identifier) sc.tid, sc.task_id, sc.priority
                FROM shard_candidates sc
                ORDER BY sc.identifier, sc.priority DESC, sc.task_id ASC
            ),
            claimer AS (
                SELECT ?::int AS max_rows, ?::bigint AS node_id
            ),
            picked AS MATERIALIZED (
                SELECT q.ctid AS tid, q.task_id
                FROM heads h
                JOIN varde.run_queue q ON q.ctid = h.tid
                WHERE q.state = 0
                ORDER BY h.priority DESC, h.task_id ASC
                LIMIT (SELECT cr.max_rows FROM claimer cr)
                FOR UPDATE OF q SKIP LOCKED
            ),
            picked_moved AS MATERIALIZED (
                SELECT q.task_id
                FROM heads h
                JOIN varde.run_queue q ON q.task_id = h.task_id
                WHERE q.state = 0
                  AND h.task_id <> ALL (ARRAY(SELECT p.task_id FROM picked p))
                ORDER BY h.priority DESC, h.task_id ASC
                LIMIT (SELECT cr.max_rows FROM claimer cr) - (SELECT count(*) FROM picked)
                FOR UPDATE OF q SKIP LOCKED
            ),
            claimed_in_place AS (
                UPDATE varde.run_queue q
                SET state   = 1,
                    node_id = (SELECT cr.node_id FROM claimer cr),
                    claims  = q.claims + 1
                WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
            ),
            claimed_moved AS (
                UPDATE varde.run_queue q
                SET state   = 1,
                    node_id = (SELECT cr.node_id FROM claimer cr),
                    claims  = q.claims + 1
                WHERE q.task_id = ANY (ARRAY(
                    SELECT p.task_id FROM picked p
                    WHERE p.task_id <> ALL (ARRAY(SELECT cp.task_id FROM claimed_in_place cp))
                    UNION ALL
                    SELECT pm.task_id FROM picked_moved pm
                ))
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
            ),
            claimed AS (
                SELECT * FROM claimed_in_place
                UNION ALL
                SELECT * FROM claimed_moved
            )
            """;
    }

    static String singularOwnedClaimSql(LaneBlocking laneBlocking) {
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
            owned AS MATERIALIZED (
                SELECT ss.lane_shard
                FROM unnest(?::smallint[], ?::bigint[]) AS u(shard, epoch)
                JOIN varde.singular_shard ss
                  ON ss.topic_id = ? AND ss.lane_shard = u.shard
                WHERE ss.node_id = ?
                  AND ss.epoch = u.epoch
                  AND ss.lease_until > (SELECT ts.wall_now FROM ts)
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
            """.formatted(laneBlocking.code()) + singularOwnedPickAndClaim(laneBlocking) + """
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id,
                   0::bigint AS owned_mask, false AS can_claim,
                   0::smallint AS actual_ordering, false AS record_succeeded,
                   0::smallint AS actual_lane_blocking
            FROM claimed c
            UNION ALL
            SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
                   NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
                   COALESCE((SELECT bit_or(1::bigint << o.lane_shard) FROM owned o), 0::bigint),
                   COALESCE((SELECT cx.can_claim FROM ctx cx), false),
                   COALESCE((SELECT cx.ordering FROM ctx cx), -1::smallint),
                   COALESCE((SELECT cx.record_succeeded FROM ctx cx), false),
                   COALESCE((SELECT cx.lane_blocking FROM ctx cx), 0::smallint)
            """;
    }

    private static String singularBatchSql(LaneBlocking laneBlocking) {
        return """
            WITH active_idents AS MATERIALIZED (
                SELECT a.identifier
                FROM varde.run_queue a
                WHERE a.topic_id = ?
                  AND a.lane_shard = ANY(?::smallint[])
                  AND a.state = 1
                  AND a.lane_shard IS NOT NULL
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
            shard_candidates AS (
                SELECT ls.ord, q.task_id, q.identifier, q.priority
                FROM unnest(?::smallint[]) WITH ORDINALITY AS ls(shard, ord)
                CROSS JOIN LATERAL (
                    SELECT q.task_id, q.identifier, q.priority
                    FROM varde.run_queue q
                    WHERE q.topic_id = ?
                      AND q.lane_shard = ls.shard
                      AND q.state = 0
                      AND q.lane_shard IS NOT NULL
                      AND NOT EXISTS (SELECT 1 FROM active_idents a WHERE a.identifier = q.identifier)
                      AND (
                          NOT (SELECT any_waiting FROM has_waiting)
                          OR NOT EXISTS (
                              SELECT 1 FROM varde.run_queue r
                              WHERE r.topic_id = ?
                                AND r.identifier = q.identifier
                                AND r.state = 2
                                AND r.claims > 0
                                AND r.lane_shard IS NOT NULL
                                AND (r.priority > q.priority OR (r.priority = q.priority AND r.task_id < q.task_id))
                          )
                      )
            """ + laneBlockingPredicates(laneBlocking, "ls.shard") + """
                    ORDER BY q.priority DESC, q.task_id ASC
                    LIMIT ?
                ) q
            ),
            heads AS (
                SELECT DISTINCT ON (sc.identifier) sc.ord, sc.task_id, sc.priority
                FROM shard_candidates sc
                ORDER BY sc.identifier, sc.ord ASC, sc.priority DESC, sc.task_id ASC
            ),
            picked AS (
                SELECT q.task_id
                FROM heads h
                JOIN varde.run_queue q ON q.task_id = h.task_id
                WHERE q.state = 0
                  AND EXISTS (
                      SELECT 1 FROM varde.topic t
                      WHERE t.id = ?
                        AND t.paused_at IS NULL
                        AND t.lane_blocking = %d
                  )
                ORDER BY h.ord ASC, h.priority DESC, q.task_id ASC
                LIMIT ?
                FOR UPDATE OF q SKIP LOCKED
            ),
            claimed AS (
                UPDATE varde.run_queue q
                SET state   = 1,
                    node_id = ?,
                    claims  = q.claims + 1
                WHERE q.task_id = ANY (ARRAY(SELECT p.task_id FROM picked p))
                RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
                          q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
            )
            SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
                   c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
            FROM claimed c
            """.formatted(laneBlocking.code());
    }

    private final DbClock clock;
    /**
     * Non-authoritative dispatch hint ({@code topicId -> 0 (FIFO) | 1 (SINGULAR)}).
     * Every SQL statement verifies {@code varde.topic.ordering} inside the transaction, so a stale
     * or cross-database hint never affects correctness and self-heals on the first mismatched call.
     */
    private final ConcurrentHashMap<Integer, Short> orderingHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> true} when {@code succeeded_retention_days > 0}). */
    private final ConcurrentHashMap<Integer, Boolean> recordSucceededHint = new ConcurrentHashMap<>();
    /** Non-authoritative hint ({@code topicId -> LaneBlocking}) verified by every SINGULAR claim SQL statement. */
    private final ConcurrentHashMap<Integer, LaneBlocking> laneBlockingHint = new ConcurrentHashMap<>();
    /** Per-(topic, node) SINGULAR shard lease ownership + in-flight same-node serialization masks. */
    private final ConcurrentHashMap<ShardKey, ShardLeases> shardLeases = new ConcurrentHashMap<>();

    private record ShardKey(int topicId, long nodeId) {}

    @SuppressWarnings("ArrayRecordComponent")
    record ShardCheckout(long mask, Short[] shards, Long[] epochs) {
        static final ShardCheckout EMPTY = new ShardCheckout(0L, new Short[0], new Long[0]);

        boolean isEmpty() {
            return mask == 0L;
        }
    }

    /**
     * Tracks leased shards, their epochs, and currently in-flight shards for one {@code (topicId, nodeId)} pair.
     * {@code busyMask} guarantees at most one 1-RTT statement on this node operates on a given shard at a time,
     * while {@code varde.singular_shard} row locks ({@code FOR SHARE} vs {@code FOR UPDATE}) plus monotonic
     * {@code epoch} fencing serialize against cross-node steals and explicit-tx claims under
     * {@code READ COMMITTED}.
     *
     * <p>An epoch in {@code ownedMask} is trusted: no statement of this node can still be running on the shard
     * except the one that has it checked out. Renewing a trusted lease keeps its epoch. A lease is evicted when
     * its statement failed (the server may still execute it) or found another epoch or owner, and re-acquiring
     * it always bumps the epoch.
     */
    static final class ShardLeases {
        final ReentrantLock renewLock = new ReentrantLock();
        private final long[] epochs = new long[64];
        private long ownedMask;
        private long busyMask;
        private long renewAtNanos;
        private long leasedAtNanos;
        private long lastOffsetMicros;
        private int cursor;

        synchronized long snapshotOwned() {
            return ownedMask;
        }

        synchronized boolean needsRenew(long offsetMicros) {
            return ownedMask == 0L || offsetMicros != lastOffsetMicros || System.nanoTime() - renewAtNanos >= 0L;
        }

        /**
         * True while the leases of the last acquisition still run long enough to go on claiming with them, so a
         * renewal may be left to whoever is already renewing. Never true right after a clock move, which may
         * have expired them.
         */
        synchronized boolean comfortablyLeased(long offsetMicros) {
            return ownedMask != 0L
                && offsetMicros == lastOffsetMicros
                && System.nanoTime() - leasedAtNanos < 2 * SHARD_RENEW_INTERVAL_NANOS;
        }

        /** The trusted epoch per shard, {@code -1} for shards this node does not trust. */
        synchronized Long[] trustedEpochs() {
            Long[] out = new Long[64];
            for (int s = 0; s < 64; s++) {
                out[s] = (ownedMask & (1L << s)) != 0L ? epochs[s] : -1L;
            }
            return out;
        }

        synchronized long updateOwned(Short[] shards, Long[] newEpochs, long offsetMicros) {
            long newOwned = 0L;
            boolean evictedMeanwhile = false;
            int len = Math.min(shards.length, newEpochs.length);
            for (int i = 0; i < len; i++) {
                int s = shards[i] & 63;
                long bit = 1L << s;
                if ((ownedMask & bit) == 0L && epochs[s] == newEpochs[i]) {
                    // Evicted while the renewal ran, which kept the epoch of the lost statement
                    evictedMeanwhile = true;
                    continue;
                }
                newOwned |= bit;
                epochs[s] = newEpochs[i];
            }
            this.ownedMask = newOwned;
            this.lastOffsetMicros = offsetMicros;
            long now = System.nanoTime();
            this.leasedAtNanos = now;
            this.renewAtNanos = now + (evictedMeanwhile ? 0L : SHARD_RENEW_INTERVAL_NANOS);
            return newOwned;
        }

        synchronized ShardCheckout tryCheckoutShards(int maxCount) {
            long avail = ownedMask & ~busyMask;
            if (avail == 0L || maxCount <= 0) {
                return ShardCheckout.EMPTY;
            }
            long picked = 0L;
            int count = 0;
            int c = cursor;
            for (int step = 0; step < 64 && count < maxCount; step++) {
                int s = (c + step) & 63;
                long bit = 1L << s;
                if ((avail & bit) != 0L) {
                    picked |= bit;
                    count++;
                    cursor = (s + 1) & 63;
                }
            }
            busyMask |= picked;
            return snapshotCheckout(picked);
        }

        synchronized ShardCheckout tryCheckoutAllFree(long excludeMask) {
            long avail = ownedMask & ~busyMask & ~excludeMask;
            if (avail == 0L) {
                return ShardCheckout.EMPTY;
            }
            busyMask |= avail;
            return snapshotCheckout(avail);
        }

        private ShardCheckout snapshotCheckout(long mask) {
            int n = Long.bitCount(mask);
            Short[] sArr = new Short[n];
            Long[] eArr = new Long[n];
            long m = mask;
            int i = 0;
            while (m != 0L) {
                int s = Long.numberOfTrailingZeros(m);
                sArr[i] = (short) s;
                eArr[i] = epochs[s];
                i++;
                m &= m - 1L;
            }
            return new ShardCheckout(mask, sArr, eArr);
        }

        /** Ends a checkout and evicts the shards not in {@code confirmedOwnedMask}; the next claim re-acquires them. */
        synchronized void releaseShards(ShardCheckout checkout, long confirmedOwnedMask) {
            if (checkout.mask == 0L) {
                return;
            }
            busyMask &= ~checkout.mask;
            long lost = checkout.mask & ~confirmedOwnedMask;
            if (lost != 0L) {
                for (int i = 0; i < checkout.shards.length; i++) {
                    int s = checkout.shards[i] & 63;
                    long bit = 1L << s;
                    if ((lost & bit) != 0L && epochs[s] == checkout.epochs[i]) {
                        ownedMask &= ~bit;
                        renewAtNanos = System.nanoTime();
                    }
                }
            }
        }
    }

    TaskClaimer(DbClock clock) {
        this.clock = clock;
    }

    ShardLeases leases(int topicId, long nodeId) {
        return shardLeases.computeIfAbsent(new ShardKey(topicId, nodeId), k -> new ShardLeases());
    }

    short orderingHint(int topicId) {
        return orderingHint.getOrDefault(topicId, (short) 0);
    }

    void recordOrderingHint(int topicId, short ordering) {
        orderingHint.put(topicId, ordering);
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
        return claimFifoWithContext(conn, topicId, nodeId, limit, startShard, offsetMicros);
    }

    /** True when the (non-authoritative) ordering hint says the topic is FIFO, i.e. a claim is one statement. */
    boolean isFifoHint(int topicId) {
        return orderingHint(topicId) != 1;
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
        ShardLeases l = leases(topicId, nodeId);
        l.renewLock.lock();
        try {
            long offsetMicros = clock.offsetMicros();
            int start = startShard & 63;
            for (int attempt = 0; attempt < 2; attempt++) {
                Short[] shards;
                Long[] epochs;
                int totalShards;
                try (PreparedStatement ps = HotPlan.prepare(conn, ACQUIRE_SINGULAR_SHARDS)) {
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
    void ensureLeases(Connection conn, int topicId, long nodeId, int startShard, ShardLeases l)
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
        ShardLeases l = leases(topicId, nodeId);
        ensureLeases(conn, topicId, nodeId, startShard, l);
        int initialPick = Math.min(8, Math.max(1, limit));
        long triedMask = 0L;

        ShardCheckout firstCheckout = l.tryCheckoutShards(initialPick);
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
        ShardCheckout remCheckout = l.tryCheckoutAllFree(triedMask);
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
        for (int attempt = 0; attempt < MAX_STEAL_ATTEMPTS && l.snapshotOwned() != -1L; attempt++) {
            acquireSingularShards(conn, topicId, nodeId, true, startShard);
            ShardCheckout stolen = l.tryCheckoutAllFree(triedMask);
            if (stolen.isEmpty()) {
                break;
            }
            OwnedClaimRes afterSteal = runSingularOwnedClaim(
                conn, topicId, nodeId, limit, stolen, l, synchronousCommit);
            triedMask |= afterSteal.confirmedMask();
            if (afterSteal.fallback()) {
                return null;
            }
            if (!afterSteal.canClaim() || !afterSteal.rows().isEmpty()) {
                return afterSteal.rows();
            }
            if (afterSteal.confirmedMask() == stolen.mask()) {
                break;
            }
        }
        return List.of();
    }

    private record OwnedClaimRes(List<ClaimedRow> rows, boolean canClaim, boolean fallback, long confirmedMask) {}

    private OwnedClaimRes runSingularOwnedClaim(
        Connection conn,
        int topicId,
        long nodeId,
        int limit,
        ShardCheckout checkout,
        ShardLeases l,
        boolean synchronousCommit
    ) throws SQLException {
        long confirmedMask = 0L;
        try {
            long offsetMicros = clock.offsetMicros();
            int perShardLimit = ownedPerShardLimit(limit, checkout.shards().length);
            LaneBlocking hint = laneBlockingHint(topicId);

            for (int attempt = 0; attempt < 2; attempt++) {
                List<ClaimedRow> rows = new ArrayList<>();
                long ownedMask = 0L;
                boolean canClaim = false;
                short actualOrdering = -1;
                boolean recordSucceeded = false;
                short actualLaneBlocking = 0;

                try (PreparedStatement ps = HotPlan.prepare(conn, CLAIM_SINGULAR_OWNED_LEAN[hint.code()], synchronousCommit)) {
                    int idx = 1;
                    ps.setLong(idx++, offsetMicros);
                    ps.setLong(idx++, nodeId);
                    ps.setInt(idx++, topicId);
                    ps.setArray(idx++, conn.createArrayOf("smallint", checkout.shards()));
                    ps.setArray(idx++, conn.createArrayOf("bigint", checkout.epochs()));
                    ps.setInt(idx++, topicId);
                    ps.setLong(idx++, nodeId);
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    ps.setInt(idx++, topicId);
                    idx = bindLaneBlockingPredicateParams(ps, idx, topicId, hint);
                    ps.setInt(idx++, perShardLimit);
                    ps.setInt(idx++, limit);
                    ps.setLong(idx, nodeId);
                    try (ResultSet rs = HotPlan.executeQuery(ps)) {
                        while (rs.next()) {
                            rs.getLong(1);
                            if (rs.wasNull()) {
                                ownedMask = rs.getLong(12);
                                canClaim = rs.getBoolean(13);
                                actualOrdering = rs.getShort(14);
                                recordSucceeded = rs.getBoolean(15);
                                actualLaneBlocking = rs.getShort(16);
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
                if (actualOrdering != 1 || !canClaim) {
                    return new OwnedClaimRes(List.of(), false, false, 0L);
                }
                if (actualLaneBlocking != hint.code()) {
                    LaneBlocking actual = LaneBlocking.fromCode(actualLaneBlocking);
                    recordLaneBlockingHint(topicId, actual);
                    hint = actual;
                    continue;
                }
                confirmedMask = ownedMask;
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
