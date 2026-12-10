package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import org.jspecify.annotations.Nullable;

/**
 * Enqueues tasks into {@code varde.task_body} + {@code varde.run_queue}.
 *
 * <p>Plain appends run in a single round-trip CTE. Tasks with {@code dedupKey} or {@code COALESCE}
 * run per-item so conflicts and body upserts stay easy to read and reason about.
 */
final class TaskPusher {

    private final DbClock clock;

    TaskPusher(DbClock clock) {
        this.clock = clock;
    }

    List<PushResult> pushBatch(Connection conn, short topicId, List<EncodedPush> items) throws SQLException {
        if (items.isEmpty()) {
            return List.of();
        }

        boolean allSimple = true;
        for (EncodedPush item : items) {
            if (item.coalescable() || item.dedupKey() != null) {
                allSimple = false;
                break;
            }
        }
        if (allSimple) {
            return pushSimpleBatch(conn, topicId, items, clock.offsetMicros());
        }

        Instant now = clock.txNow(conn);
        boolean isSingular = isSingularTopic(conn, topicId);
        List<PushResult> results = new ArrayList<>(items.size());
        for (EncodedPush item : items) {
            if (item.dedupKey() != null) {
                results.add(pushDedup(conn, topicId, isSingular, item, now));
            } else if (item.coalescable()) {
                results.add(pushCoalesce(conn, topicId, isSingular, item, now));
            } else {
                results.add(pushAppend(conn, topicId, isSingular, item, now));
            }
        }
        return results;
    }

    private static boolean isSingularTopic(Connection conn, short topicId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT ordering = 1 FROM varde.topic WHERE id = ?")) {
            ps.setShort(1, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getBoolean(1);
            }
        }
    }

    /** Single round-trip CTE for plain appends (no extra SELECT now() or topic lookup RTT). */
    private static List<PushResult> pushSimpleBatch(
        Connection conn,
        short topicId,
        List<EncodedPush> items,
        long offsetMicros
    ) throws SQLException {
        int n = items.size();
        String[] identifiers = new String[n];
        String[] contentTypes = new String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        String[] headers = new String[n];
        String[] systemMetas = new String[n];
        Short[] priorities = new Short[n];
        @Nullable Timestamp[] runAts = new @Nullable Timestamp[n];
        @Nullable Timestamp[] expiresAts = new @Nullable Timestamp[n];
        @Nullable Long[] parentIds = new @Nullable Long[n];
        @Nullable Long[] rootIds = new @Nullable Long[n];

        for (int i = 0; i < n; i++) {
            EncodedPush e = items.get(i);
            identifiers[i] = e.identifier();
            contentTypes[i] = e.contentType();
            payloads[i] = e.payload();
            headers[i] = e.headersJson();
            systemMetas[i] = e.systemMetaJson();
            priorities[i] = e.priority();
            runAts[i] = e.runAt() != null ? Timestamp.from(e.runAt()) : null;
            expiresAts[i] = e.expiresAt() != null ? Timestamp.from(e.expiresAt()) : null;
            parentIds[i] = e.parentId();
            rootIds[i] = e.rootId();
        }

        String sql = """
            WITH ctx AS (
                SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
                       COALESCE((SELECT ordering = 1 FROM varde.topic WHERE id = ?), false) AS is_singular
            ),
            items AS MATERIALIZED (
                SELECT
                    u.ord::int                                                                          AS idx,
                    nextval('varde.task_id_seq')                                                        AS id,
                    ctx.ts_now                                                                          AS created_at,
                    u.ident                                                                             AS identifier,
                    CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint ELSE NULL::smallint END AS lane_shard,
                    COALESCE(u.ctype, 'bin')                                                            AS content_type,
                    u.payload                                                                           AS payload,
                    COALESCE(u.hdrs, '{}'::jsonb)                                                       AS headers,
                    COALESCE(u.smeta, '{}'::jsonb)                                                      AS system_meta,
                    u.parent_id                                                                         AS parent_id,
                    u.root_id                                                                           AS root_id,
                    COALESCE(u.prio, 0::smallint)                                                       AS priority,
                    COALESCE(u.rat, ctx.ts_now)                                                         AS run_at,
                    u.eat                                                                               AS expires_at
                FROM ctx,
                     unnest(?, ?, ?, ?::jsonb[], ?::jsonb[], ?, ?, ?, ?, ?)
                     WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, eat, parent_id, root_id, ord)
            ),
            ins_body AS (
                INSERT INTO varde.task_body (
                    id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                    parent_id, root_id
                )
                SELECT id, created_at, ?, identifier, content_type, payload, headers, system_meta,
                       parent_id, root_id
                FROM items
                RETURNING id
            ),
            ins_queue AS (
                INSERT INTO varde.run_queue (
                    task_id, created_at, topic_id, lane_shard, identifier,
                    dedup_key, coalescable, state, priority, run_at, expires_at
                )
                SELECT
                    id, created_at, ?, lane_shard, identifier,
                    NULL, false,
                    CASE WHEN run_at <= created_at THEN 0::smallint ELSE 2::smallint END,
                    priority, run_at, expires_at
                FROM items
                RETURNING task_id
            )
            SELECT items.idx, items.id
            FROM items
            ORDER BY items.idx
            """;

        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, offsetMicros);
            ps.setShort(2, topicId);
            ps.setArray(3, conn.createArrayOf("text", identifiers));
            ps.setArray(4, conn.createArrayOf("text", contentTypes));
            ps.setArray(5, conn.createArrayOf("bytea", payloads));
            ps.setArray(6, conn.createArrayOf("text", headers));
            ps.setArray(7, conn.createArrayOf("text", systemMetas));
            ps.setArray(8, conn.createArrayOf("int2", priorities));
            ps.setArray(9, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(10, conn.createArrayOf("timestamptz", expiresAts));
            ps.setArray(11, conn.createArrayOf("bigint", parentIds));
            ps.setArray(12, conn.createArrayOf("bigint", rootIds));
            ps.setShort(13, topicId);
            ps.setShort(14, topicId);

            List<PushResult> results = new ArrayList<>(n);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    results.add(new PushResult(rs.getLong(2), PushResult.Status.ENQUEUED));
                }
            }
            return results;
        }
    }

    private static PushResult pushDedup(Connection conn, short topicId, boolean isSingular, EncodedPush item, Instant now)
            throws SQLException {
        long newId = nextTaskId(conn);
        Instant runAt = item.runAt() != null ? item.runAt() : now;
        short state = !runAt.isAfter(now) ? (short) 0 : (short) 2;

        String insertQueue = """
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (?, ?, ?, CASE WHEN ? THEN (hashtext(?) & 63)::smallint ELSE NULL::smallint END, ?, ?, false, ?, ?, ?, ?)
            ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
            RETURNING task_id
            """;
        Long insertedId = null;
        try (PreparedStatement ps = conn.prepareStatement(insertQueue)) {
            ps.setLong(1, newId);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setShort(3, topicId);
            ps.setBoolean(4, isSingular);
            ps.setString(5, item.identifier());
            ps.setString(6, item.identifier());
            ps.setString(7, item.dedupKey());
            ps.setShort(8, state);
            ps.setShort(9, item.priority());
            ps.setTimestamp(10, Timestamp.from(runAt));
            setNullableTimestamp(ps, 11, item.expiresAt());
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    insertedId = rs.getLong(1);
                }
            }
        }

        if (insertedId == null) {
            long existingId = 0L;
            String findSql = "SELECT task_id FROM varde.run_queue WHERE topic_id = ? AND dedup_key = ?";
            try (PreparedStatement ps = conn.prepareStatement(findSql)) {
                ps.setShort(1, topicId);
                ps.setString(2, item.dedupKey());
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        existingId = rs.getLong(1);
                    }
                }
            }
            return new PushResult(existingId, PushResult.Status.DEDUPLICATED);
        }

        insertTaskBody(conn, insertedId, now, topicId, item);
        return new PushResult(insertedId, PushResult.Status.ENQUEUED);
    }

    private static PushResult pushCoalesce(Connection conn, short topicId, boolean isSingular, EncodedPush item, Instant now)
            throws SQLException {
        long newId = nextTaskId(conn);
        Instant runAt = item.runAt() != null ? item.runAt() : now;
        short state = !runAt.isAfter(now) ? (short) 0 : (short) 2;

        String upsertQueue = """
            INSERT INTO varde.run_queue AS q (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (?, ?, ?, CASE WHEN ? THEN (hashtext(?) & 63)::smallint ELSE NULL::smallint END, ?, NULL, true, ?, ?, ?, ?)
            ON CONFLICT (topic_id, identifier) WHERE coalescable AND claims = 0 AND state IN (0, 2)
            DO UPDATE SET
                priority   = GREATEST(q.priority, EXCLUDED.priority),
                run_at     = LEAST(q.run_at, EXCLUDED.run_at),
                state      = CASE WHEN LEAST(q.run_at, EXCLUDED.run_at) <= ?::timestamptz THEN 0 ELSE 2 END,
                expires_at = EXCLUDED.expires_at
            RETURNING q.task_id, q.created_at
            """;
        long resId;
        Instant resCreatedAt;
        try (PreparedStatement ps = conn.prepareStatement(upsertQueue)) {
            ps.setLong(1, newId);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setShort(3, topicId);
            ps.setBoolean(4, isSingular);
            ps.setString(5, item.identifier());
            ps.setString(6, item.identifier());
            ps.setShort(7, state);
            ps.setShort(8, item.priority());
            ps.setTimestamp(9, Timestamp.from(runAt));
            setNullableTimestamp(ps, 10, item.expiresAt());
            ps.setTimestamp(11, Timestamp.from(now));
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                resId = rs.getLong(1);
                resCreatedAt = rs.getTimestamp(2).toInstant();
            }
        }

        if (resId == newId) {
            insertTaskBody(conn, resId, resCreatedAt, topicId, item);
            return new PushResult(resId, PushResult.Status.ENQUEUED);
        }

        String updateBody = """
            UPDATE varde.task_body
            SET content_type = ?,
                payload      = ?,
                headers      = CAST(? AS jsonb),
                system_meta  = CAST(? AS jsonb),
                parent_id    = COALESCE(?, parent_id),
                root_id      = COALESCE(?, root_id)
            WHERE created_at = ? AND id = ?
            """;
        try (PreparedStatement ps = conn.prepareStatement(updateBody)) {
            ps.setString(1, item.contentType() != null ? item.contentType() : "bin");
            if (item.payload() != null) {
                ps.setBytes(2, item.payload());
            } else {
                ps.setNull(2, Types.BINARY);
            }
            ps.setString(3, item.headersJson() != null ? item.headersJson() : "{}");
            ps.setString(4, item.systemMetaJson() != null ? item.systemMetaJson() : "{}");
            setNullableLong(ps, 5, item.parentId());
            setNullableLong(ps, 6, item.rootId());
            ps.setTimestamp(7, Timestamp.from(resCreatedAt));
            ps.setLong(8, resId);
            ps.executeUpdate();
        }
        return new PushResult(resId, PushResult.Status.COALESCED);
    }

    private static PushResult pushAppend(Connection conn, short topicId, boolean isSingular, EncodedPush item, Instant now)
            throws SQLException {
        long newId = nextTaskId(conn);
        Instant runAt = item.runAt() != null ? item.runAt() : now;
        short state = !runAt.isAfter(now) ? (short) 0 : (short) 2;

        insertTaskBody(conn, newId, now, topicId, item);
        String insertQueue = """
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, expires_at
            ) VALUES (?, ?, ?, CASE WHEN ? THEN (hashtext(?) & 63)::smallint ELSE NULL::smallint END, ?, NULL, false, ?, ?, ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(insertQueue)) {
            ps.setLong(1, newId);
            ps.setTimestamp(2, Timestamp.from(now));
            ps.setShort(3, topicId);
            ps.setBoolean(4, isSingular);
            ps.setString(5, item.identifier());
            ps.setString(6, item.identifier());
            ps.setShort(7, state);
            ps.setShort(8, item.priority());
            ps.setTimestamp(9, Timestamp.from(runAt));
            setNullableTimestamp(ps, 10, item.expiresAt());
            ps.executeUpdate();
        }
        return new PushResult(newId, PushResult.Status.ENQUEUED);
    }

    private static void insertTaskBody(Connection conn, long taskId, Instant createdAt, short topicId, EncodedPush item)
            throws SQLException {
        String sql = """
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            ) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS jsonb), ?, ?)
            """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, taskId);
            ps.setTimestamp(2, Timestamp.from(createdAt));
            ps.setShort(3, topicId);
            ps.setString(4, item.identifier());
            ps.setString(5, item.contentType() != null ? item.contentType() : "bin");
            if (item.payload() != null) {
                ps.setBytes(6, item.payload());
            } else {
                ps.setNull(6, Types.BINARY);
            }
            ps.setString(7, item.headersJson() != null ? item.headersJson() : "{}");
            ps.setString(8, item.systemMetaJson() != null ? item.systemMetaJson() : "{}");
            setNullableLong(ps, 9, item.parentId());
            setNullableLong(ps, 10, item.rootId());
            ps.executeUpdate();
        }
    }

    private static long nextTaskId(Connection conn) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT nextval('varde.task_id_seq')");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static void setNullableTimestamp(PreparedStatement ps, int idx, @Nullable Instant value)
            throws SQLException {
        if (value != null) {
            ps.setTimestamp(idx, Timestamp.from(value));
        } else {
            ps.setNull(idx, Types.TIMESTAMP_WITH_TIMEZONE);
        }
    }

    private static void setNullableLong(PreparedStatement ps, int idx, @Nullable Long value) throws SQLException {
        if (value != null) {
            ps.setLong(idx, value);
        } else {
            ps.setNull(idx, Types.BIGINT);
        }
    }
}
