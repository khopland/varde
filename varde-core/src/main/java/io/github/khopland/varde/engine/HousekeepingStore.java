package io.github.khopland.varde.engine;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import io.github.khopland.varde.engine.PostgresProtocol.HousekeepResult;

import org.jspecify.annotations.Nullable;

/**
 * Event-driven housekeeping in plain Java + SQL:
 * promotes due scheduled tasks, expires TTL-exceeded tasks, requeues active tasks of dead nodes
 * (dead-lettering suspected crash loops), marks expired nodes stopped, computes {@code next_wake_at},
 * and purges short-retention topic outcomes.
 */
final class HousekeepingStore {

    private final DbClock clock;

    HousekeepingStore(DbClock clock) {
        this.clock = clock;
    }

    /**
     * Phase 1 of a housekeeping pass, one statement. Promotes due scheduled tasks, expires TTL-exceeded
     * waiting/ready tasks, marks expired nodes that own no active task as stopped, repairs misaligned
     * {@code lane_shard}s, computes {@code next_wake_at}, and <em>reads</em> (never writes) the active tasks of
     * dead or missing nodes with their claim counts.
     *
     * <p>That read is {@code RequeueSelect} of {@code model/Shards.tla}: the fenced requeue that consumes it
     * ({@link #SQL_REQUEUE_DEAD}) is always a later statement with its own {@code READ COMMITTED} snapshot.
     *
     * <p>The shard-repair probes run per topic ({@code LATERAL}) and are ordered like the ready partial indexes
     * ({@code run_queue_fifo_ready_idx}, {@code run_queue_shard_ready_idx}), so with nothing to repair each
     * probe is one empty index descent; a bare {@code LIMIT} lets the planner pick a full seq scan instead.
     *
     * <p>Every write locates its rows with {@code ctid = ANY(ARRAY(SELECT tid ...))}, so it stays a Tid Scan
     * under a generic plan instead of a hash join against {@code run_queue}. No two writes touch the same
     * row, and outcome and counts match running promote, then expire, then repair as separate statements: a
     * due row whose TTL has also elapsed is locked by both {@code due} and {@code ttl}, deleted once by
     * {@code expired} and counted as promoted too; shard repair skips rows whose TTL has elapsed. A row that a
     * concurrent transaction updates between our snapshot and our row lock is left for the next pass; its due
     * {@code run_at}/{@code expires_at} then pulls {@code next_wake_at} into the past, so that pass comes at once.
     *
     * <p>{@code next_wake_at} sees the pre-statement snapshot, so rows this statement promoted or expired
     * are excluded by {@code task_id} (promoted rows still count toward the TTL minimum: they keep their
     * {@code expires_at}).
     *
     * <p>Parameters: 1 offset micros, 2 offset micros, 3 promote limit, 4 TTL limit, 5-6 SINGULAR shard-repair
     * per-topic and total limits, 7-8 FIFO shard-repair per-topic and total limits, 9 dead-node scan limit.
     */
    static final String SQL_HOUSEKEEP = """
        WITH clk AS MATERIALIZED (
            SELECT (now() + (?::bigint * interval '1 microsecond'))             AS tx_now,
                   (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS clock_now
        ),
        due AS (
            SELECT q.ctid AS tid, q.task_id
            FROM varde.run_queue q
            WHERE q.state = 2
              AND q.run_at <= (SELECT c.tx_now FROM clk c)
            ORDER BY q.run_at ASC
            LIMIT ?
            FOR UPDATE OF q SKIP LOCKED
        ),
        ttl AS (
            SELECT q.ctid AS tid
            FROM varde.run_queue q
            WHERE q.state IN (0, 2)
              AND q.expires_at IS NOT NULL
              AND q.expires_at <= (SELECT c.tx_now FROM clk c)
            ORDER BY q.expires_at ASC
            LIMIT ?
            FOR UPDATE OF q SKIP LOCKED
        ),
        promoted AS (
            UPDATE varde.run_queue q
            SET state      = 0,
                lane_shard = CASE WHEN t.ordering = 1 THEN (hashtext(q.identifier) & 63)::smallint ELSE NULL::smallint END
            FROM varde.topic t
            WHERE q.ctid = ANY (ARRAY(SELECT d.tid FROM due d))
              AND q.ctid <> ALL (ARRAY(SELECT x.tid FROM ttl x))
              AND t.id = q.topic_id
            RETURNING q.task_id, q.topic_id
        ),
        expired AS (
            DELETE FROM varde.run_queue q
            WHERE q.ctid = ANY (ARRAY(SELECT x.tid FROM ttl x))
              AND q.state IN (0, 2)
            RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
        ),
        expired_out AS (
            INSERT INTO varde.task_outcome (
                task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
            )
            SELECT e.task_id, e.created_at, (SELECT c.tx_now FROM clk c), e.topic_id, e.identifier, 3, e.claims, e.failures
            FROM expired e
            RETURNING topic_id
        ),
        %s,
        stopped AS (
            UPDATE varde.node n
            SET stopped_at = c.clock_now
            FROM clk c
            WHERE n.stopped_at IS NULL
              AND n.expires_at <= c.clock_now
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
              )
        ),
        misaligned_singular AS (
            SELECT m.tid
            FROM varde.topic t
            CROSS JOIN LATERAL (
                SELECT q.ctid AS tid
                FROM varde.run_queue q
                WHERE q.topic_id = t.id
                  AND q.state = 0
                  AND q.lane_shard IS NULL
                  AND (q.expires_at IS NULL OR q.expires_at > (SELECT c.tx_now FROM clk c))
                ORDER BY q.priority DESC, q.task_id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            ) m
            WHERE t.ordering = 1
            LIMIT ?
        ),
        misaligned_fifo AS (
            SELECT m.tid
            FROM varde.topic t
            CROSS JOIN LATERAL (
                SELECT q.ctid AS tid
                FROM varde.run_queue q
                WHERE q.topic_id = t.id
                  AND q.state = 0
                  AND q.lane_shard IS NOT NULL
                  AND (q.expires_at IS NULL OR q.expires_at > (SELECT c.tx_now FROM clk c))
                ORDER BY q.lane_shard, q.priority DESC, q.task_id ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            ) m
            WHERE t.ordering = 0
            LIMIT ?
        ),
        repaired_singular AS (
            UPDATE varde.run_queue q
            SET lane_shard = (hashtext(q.identifier) & 63)::smallint
            WHERE q.ctid = ANY (ARRAY(SELECT m.tid FROM misaligned_singular m))
              AND q.state = 0
              AND q.lane_shard IS NULL
            RETURNING q.topic_id
        ),
        repaired_fifo AS (
            UPDATE varde.run_queue q
            SET lane_shard = NULL
            WHERE q.ctid = ANY (ARRAY(SELECT m.tid FROM misaligned_fifo m))
              AND q.state = 0
              AND q.lane_shard IS NOT NULL
            RETURNING q.topic_id
        ),
        dead AS (
            SELECT
                q.task_id,
                q.claims,
                (q.lease_requeues >= GREATEST(5, t.retry_max_attempts)) AS crash_loop
            FROM varde.run_queue q
            JOIN varde.topic t ON t.id = q.topic_id
            LEFT JOIN varde.node n ON n.id = q.node_id
            WHERE q.state = 1
              AND (n.id IS NULL OR n.stopped_at IS NOT NULL OR n.expires_at <= (SELECT c.clock_now FROM clk c))
            LIMIT ?
        ),
        dead_agg AS (
            SELECT array_agg(d.task_id) AS ids, array_agg(d.claims) AS claims, array_agg(d.crash_loop) AS crash
            FROM dead d
        )
        SELECT
            ((SELECT count(*) FROM promoted)
             + (SELECT count(*) FROM due d WHERE d.task_id = ANY (ARRAY(SELECT e.task_id FROM expired e))))::int
                                                    AS promoted,
            (SELECT count(*) FROM expired_out)::int AS expired,
            ARRAY(
                SELECT p.topic_id FROM promoted p
                UNION SELECT e.topic_id FROM expired_out e
                UNION SELECT r.topic_id FROM repaired_singular r
                UNION SELECT r.topic_id FROM repaired_fifo r
            )                                       AS woken,
            da.ids                                  AS dead_ids,
            da.claims                               AS dead_claims,
            da.crash                                AS dead_crash,
            LEAST(
                (SELECT min(q.run_at) FROM varde.run_queue q
                 WHERE q.state = 2
                   AND q.task_id <> ALL (ARRAY(
                       SELECT p.task_id FROM promoted p
                       UNION ALL
                       SELECT e.task_id FROM expired e
                   ))),
                (SELECT min(q.expires_at) FROM varde.run_queue q
                 WHERE q.state IN (0, 2) AND q.expires_at IS NOT NULL
                   AND q.task_id <> ALL (ARRAY(SELECT e.task_id FROM expired e))),
                (SELECT min(n.expires_at) FROM varde.node n
                 WHERE n.stopped_at IS NULL AND n.expires_at > (SELECT c2.clock_now FROM clk c2))
            )                                       AS next_wake_at,
            c.clock_now                             AS server_now
        FROM clk c, dead_agg da
        """.formatted(BatchSql.track("expired", BatchSql.EXPIRED));

    /**
     * Phase 2, run only when phase 1 found active tasks of dead nodes: {@code RequeueApply} of
     * {@code model/Shards.tla}. A fresh {@code READ COMMITTED} snapshot, fenced on
     * {@code (task_id, claims, state = 1)}, so a task that completed or was re-claimed since phase 1 is left
     * alone. Suspected crash loops are dead-lettered instead. Expired nodes whose last active tasks this
     * statement released are then marked stopped (their rows are excluded by {@code task_id}, since the
     * statement snapshot still shows them active).
     *
     * <p>Parameters: 1 offset micros, 2 offset micros, 3 requeue ids, 4 requeue claims, 5 crash ids,
     * 6 crash claims.
     */
    static final String SQL_REQUEUE_DEAD = """
        WITH clk AS MATERIALIZED (
            SELECT (now() + (?::bigint * interval '1 microsecond'))             AS tx_now,
                   (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS clock_now
        ),
        requeued AS (
            UPDATE varde.run_queue q
            SET state            = 0,
                node_id          = NULL,
                lease_requeues   = q.lease_requeues + 1,
                progress         = NULL,
                progress_message = NULL,
                progress_at      = NULL
            FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.state   = 1
            RETURNING q.task_id, q.topic_id
        ),
        crashed AS (
            DELETE FROM varde.run_queue q
            USING unnest(?::bigint[], ?::int4[]) AS u(id, claims)
            WHERE q.task_id = u.id
              AND q.claims  = u.claims
              AND q.state   = 1
            RETURNING q.*
        ),
        crashed_dl AS (
            INSERT INTO varde.dead_letter (
                task_id, topic_id, identifier, claims, failures,
                created_at, dead_at, content_type, payload, headers, system_meta, last_error,
                parent_id, root_id, batch_id
            )
            SELECT
                d.task_id, d.topic_id, d.identifier, d.claims, d.failures,
                d.created_at, (SELECT c.tx_now FROM clk c), b.content_type, b.payload, b.headers, b.system_meta,
                'Exceeded maximum claim limit (suspected crash loop)',
                b.parent_id, b.root_id, d.batch_id
            FROM crashed d
            JOIN varde.task_body b ON b.created_at = d.created_at AND b.id = d.task_id
            RETURNING topic_id
        ),
        %s,
        stopped AS (
            UPDATE varde.node n
            SET stopped_at = c.clock_now
            FROM clk c
            WHERE n.stopped_at IS NULL
              AND n.expires_at <= c.clock_now
              AND NOT EXISTS (
                  SELECT 1 FROM varde.run_queue q
                  WHERE q.node_id = n.id
                    AND q.state = 1
                    AND q.task_id <> ALL (ARRAY(
                        SELECT r.task_id FROM requeued r
                        UNION ALL
                        SELECT x.task_id FROM crashed x
                    ))
              )
        )
        SELECT
            (SELECT count(*) FROM requeued)::int AS requeued,
            ARRAY(
                SELECT r.topic_id FROM requeued r
                UNION SELECT d.topic_id FROM crashed_dl d
            )                                    AS woken
        """.formatted(BatchSql.track("crashed", BatchSql.DEAD_LETTERED));

    HousekeepResult promoteAndExpire(Connection conn, int limit) throws SQLException {
        long offsetMicros = clock.offsetMicros();
        Set<Short> wokenTopics = new LinkedHashSet<>();
        int promoted;
        int expiredTtl;
        @Nullable Instant nextWakeAt;
        Instant serverNow;
        List<Long> deadIds = new ArrayList<>();
        List<Integer> deadClaims = new ArrayList<>();
        List<Long> crashIds = new ArrayList<>();
        List<Integer> crashClaims = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(SQL_HOUSEKEEP)) {
            ps.setLong(1, offsetMicros);
            ps.setLong(2, offsetMicros);
            ps.setInt(3, limit);
            ps.setInt(4, limit);
            ps.setInt(5, limit);
            ps.setInt(6, limit);
            ps.setInt(7, limit);
            ps.setInt(8, limit);
            ps.setInt(9, limit);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                promoted = rs.getInt(1);
                expiredTtl = rs.getInt(2);
                addTopics(rs.getArray(3), wokenTopics);
                Array ids = rs.getArray(4);
                if (ids != null) {
                    Object[] idv = (Object[]) ids.getArray();
                    Object[] claimv = (Object[]) rs.getArray(5).getArray();
                    Object[] crashv = (Object[]) rs.getArray(6).getArray();
                    for (int i = 0; i < idv.length; i++) {
                        long id = ((Number) idv[i]).longValue();
                        int claims = ((Number) claimv[i]).intValue();
                        if (Boolean.TRUE.equals(crashv[i])) {
                            crashIds.add(id);
                            crashClaims.add(claims);
                        } else {
                            deadIds.add(id);
                            deadClaims.add(claims);
                        }
                    }
                }
                Timestamp wake = rs.getTimestamp(7);
                nextWakeAt = wake != null ? wake.toInstant() : null;
                serverNow = rs.getTimestamp(8).toInstant();
            }
        }

        int requeued = 0;
        if (!deadIds.isEmpty() || !crashIds.isEmpty()) {
            try (PreparedStatement ps = conn.prepareStatement(SQL_REQUEUE_DEAD)) {
                ps.setLong(1, offsetMicros);
                ps.setLong(2, offsetMicros);
                ps.setArray(3, conn.createArrayOf("bigint", deadIds.toArray(Long[]::new)));
                ps.setArray(4, conn.createArrayOf("int4", deadClaims.toArray(Integer[]::new)));
                ps.setArray(5, conn.createArrayOf("bigint", crashIds.toArray(Long[]::new)));
                ps.setArray(6, conn.createArrayOf("int4", crashClaims.toArray(Integer[]::new)));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    requeued = rs.getInt(1);
                    addTopics(rs.getArray(2), wokenTopics);
                }
            }
        }

        return new HousekeepResult(promoted, expiredTtl, requeued, nextWakeAt, serverNow, wokenTopics);
    }

    private static void addTopics(@Nullable Array topics, Set<Short> out) throws SQLException {
        if (topics == null) {
            return;
        }
        for (Object id : (Object[]) topics.getArray()) {
            out.add(((Number) id).shortValue());
        }
    }

    /** SQL expression for a {@code varde.topic} row's longest outcome retention, in days. */
    static final String LONGEST_OUTCOME_RETENTION = "GREATEST(succeeded_retention_days, filtered_retention_days, "
        + "cancelled_retention_days, expired_retention_days, discarded_retention_days)";

    /**
     * Deletes outcomes (and their bodies) whose topic and outcome retention is shorter than the shared partition
     * horizon (the longest outcome retention of any topic, which whole-partition drops honour). Pure DML so it
     * also runs on DML-only deployments.
     */
    int purgeShortRetention(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 3)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }

        Instant now = clock.txNow(conn);
        List<ShortRetention> shortRetentions = new ArrayList<>();
        String pairsSql = """
            WITH horizon AS (
                SELECT max(%s) AS days FROM varde.topic
            )
            SELECT t.id, v.outcome, v.days
            FROM varde.topic t
            CROSS JOIN horizon h
            CROSS JOIN LATERAL (VALUES
                (1::smallint, t.succeeded_retention_days),
                (2::smallint, t.cancelled_retention_days),
                (3::smallint, t.expired_retention_days),
                (4::smallint, t.discarded_retention_days),
                (5::smallint, t.filtered_retention_days)
            ) AS v(outcome, days)
            WHERE v.days < h.days
            ORDER BY t.id, v.outcome
            """.formatted(LONGEST_OUTCOME_RETENTION);
        try (PreparedStatement ps = conn.prepareStatement(pairsSql);
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                shortRetentions.add(new ShortRetention(rs.getShort(1), rs.getShort(2), rs.getInt(3)));
            }
        }

        int total = 0;
        String deleteOutcomesSql = """
            WITH doomed AS (
                SELECT o.completed_at, o.task_id
                FROM varde.task_outcome o
                WHERE o.topic_id = ?
                  AND o.outcome = ?
                  AND o.completed_at < ?
                ORDER BY o.completed_at
                LIMIT ?
            )
            DELETE FROM varde.task_outcome o
            USING doomed d
            WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
            RETURNING o.task_id, o.created_at
            """;
        String deleteBodiesSql = """
            DELETE FROM varde.task_body b
            USING unnest(?, ?) AS u(id, created_at)
            WHERE b.created_at = u.created_at AND b.id = u.id
            """;

        for (ShortRetention sr : shortRetentions) {
            Instant cutoff = now.minus(java.time.Duration.ofDays(sr.retentionDays()));
            List<Long> ids = new ArrayList<>();
            List<Timestamp> createdAts = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(deleteOutcomesSql)) {
                ps.setShort(1, sr.topicId());
                ps.setShort(2, sr.outcome());
                ps.setTimestamp(3, Timestamp.from(cutoff));
                ps.setInt(4, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        ids.add(rs.getLong(1));
                        createdAts.add(rs.getTimestamp(2));
                    }
                }
            }
            if (!ids.isEmpty()) {
                try (PreparedStatement ps = conn.prepareStatement(deleteBodiesSql)) {
                    ps.setArray(1, conn.createArrayOf("bigint", ids.toArray(Long[]::new)));
                    ps.setArray(2, conn.createArrayOf("timestamptz", createdAts.toArray(Timestamp[]::new)));
                    ps.executeUpdate();
                }
                total += ids.size();
            }
        }
        return total;
    }

    private record ShortRetention(short topicId, short outcome, int retentionDays) {}

    /**
     * Deletes up to {@code limit} dead letters per topic that died longer ago than the topic's dead-letter
     * retention (topics without one keep theirs), with their original {@code task_body} rows. No outcome row
     * is written. On a {@code SINGULAR} topic with {@code blockLaneOnDeadLetter}, this unblocks the key.
     */
    int purgeExpiredDeadLetters(Connection conn, int limit) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT pg_try_advisory_xact_lock(1003, 4)");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            if (!rs.getBoolean(1)) {
                return 0;
            }
        }
        Instant now = clock.txNow(conn);
        List<ShortRetention> topics = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT id, dead_letter_retention_days FROM varde.topic WHERE dead_letter_retention_days IS NOT NULL ORDER BY id");
             ResultSet rs = ps.executeQuery()) {
            while (rs.next()) {
                topics.add(new ShortRetention(rs.getShort(1), (short) 0, rs.getInt(2)));
            }
        }
        String sql = """
            WITH doomed AS (
                SELECT d.task_id
                FROM varde.dead_letter d
                WHERE d.topic_id = ?
                  AND d.dead_at < ?
                ORDER BY d.dead_at
                LIMIT ?
            ),
            dl AS (
                DELETE FROM varde.dead_letter d
                USING doomed x
                WHERE d.task_id = x.task_id
                RETURNING d.task_id, d.created_at
            ),
            body AS (
                DELETE FROM varde.task_body b
                USING dl
                WHERE b.created_at = dl.created_at AND b.id = dl.task_id
            )
            SELECT count(*) FROM dl
            """;
        int total = 0;
        for (ShortRetention topic : topics) {
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setShort(1, topic.topicId());
                ps.setTimestamp(2, Timestamp.from(now.minus(java.time.Duration.ofDays(topic.retentionDays()))));
                ps.setInt(3, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    total += rs.getInt(1);
                }
            }
        }
        return total;
    }

    /**
     * Deletes up to {@code limit} attempt-error rows of finished tasks (no longer queued or dead-lettered)
     * older than their topic's longest outcome retention. Rows of queued or dead-lettered tasks are kept whatever their age.
     */
    int pruneAttemptErrors(Connection conn, int limit) throws SQLException {
        String sql = """
            WITH doomed AS (
                SELECT e.task_id, e.attempt
                FROM varde.task_attempt_error e
                JOIN varde.topic t ON t.id = e.topic_id
                WHERE e.failed_at < ?::timestamptz - make_interval(days => %s)
                  AND NOT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.task_id = e.task_id)
                  AND NOT EXISTS (SELECT 1 FROM varde.dead_letter d WHERE d.task_id = e.task_id)
                ORDER BY e.failed_at
                LIMIT ?
            )
            DELETE FROM varde.task_attempt_error x
            USING doomed d
            WHERE x.task_id = d.task_id AND x.attempt = d.attempt
            """.formatted(LONGEST_OUTCOME_RETENTION);
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(clock.txNow(conn)));
            ps.setInt(2, limit);
            return ps.executeUpdate();
        }
    }
}
