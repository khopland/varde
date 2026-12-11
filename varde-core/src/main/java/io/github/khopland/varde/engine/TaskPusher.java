package io.github.khopland.varde.engine;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import io.github.khopland.varde.PushResult;
import io.github.khopland.varde.engine.PostgresProtocol.EncodedPush;

import org.jspecify.annotations.Nullable;

/**
 * Enqueues tasks into {@code varde.task_body} + {@code varde.run_queue} using plain Java + SQL CTEs
 * (zero PL/pgSQL).
 *
 * <ul>
 *   <li>Single plain appends use a scalar CTE (1 RTT, zero JDBC {@code Array} allocations).</li>
 *   <li>Multi-item plain appends run in a single {@code unnest} CTE (1 RTT).</li>
 *   <li>{@code dedupKey} pushes pre-deduplicate in-batch keys and run in a single {@code ON CONFLICT DO NOTHING} CTE (1 RTT).</li>
 *   <li>{@code COALESCE} pushes pre-collapse in-batch identifiers and run in a single {@code ON CONFLICT DO UPDATE} CTE (1 RTT).</li>
 *   <li>Mixed batches partition into plain/dedup/coalesce groups without downgrading to per-item loops,
 *       preserving original draft index order in the returned {@link PushResult} list.</li>
 * </ul>
 */
final class TaskPusher {

    /** Single-item plain append CTE: 1 RTT, zero {@code createArrayOf} allocations. */
    static final String SQL_PUSH_SINGLE_APPEND = """
        WITH ctx AS (
            SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
                   COALESCE((SELECT ordering = 1 FROM varde.topic WHERE id = ?), false) AS is_singular
        ),
        p AS (
            SELECT
                ?::text        AS ident,
                ?::text        AS ctype,
                ?::bytea       AS payload,
                ?::jsonb       AS hdrs,
                ?::jsonb       AS smeta,
                ?::bigint      AS parent_id,
                ?::bigint      AS root_id,
                ?::smallint    AS prio,
                ?::timestamptz AS rat,
                ?::bigint      AS delay_us,
                ?::timestamptz AS eat,
                ?::bigint      AS ttl_us
        ),
        item AS MATERIALIZED (
            SELECT
                nextval('varde.task_id_seq')                                                         AS id,
                ctx.ts_now                                                                           AS created_at,
                p.ident                                                                              AS identifier,
                CASE WHEN ctx.is_singular THEN (hashtext(p.ident) & 63)::smallint ELSE NULL::smallint END AS lane_shard,
                COALESCE(p.ctype, 'bin')                                                             AS content_type,
                p.payload                                                                            AS payload,
                COALESCE(p.hdrs, '{}'::jsonb)                                                        AS headers,
                COALESCE(p.smeta, '{}'::jsonb)                                                       AS system_meta,
                p.parent_id                                                                          AS parent_id,
                p.root_id                                                                            AS root_id,
                COALESCE(p.prio, 0::smallint)                                                        AS priority,
                COALESCE(
                    p.rat,
                    CASE WHEN p.delay_us IS NOT NULL AND p.delay_us > 0
                         THEN ctx.ts_now + (p.delay_us * interval '1 microsecond')
                         ELSE ctx.ts_now END
                )                                                                                    AS run_at,
                COALESCE(
                    p.eat,
                    CASE WHEN p.ttl_us IS NOT NULL
                         THEN ctx.ts_now + (p.ttl_us * interval '1 microsecond')
                         ELSE NULL::timestamptz END
                )                                                                                    AS expires_at
            FROM ctx, p
        ),
        ins_body AS (
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            )
            SELECT id, created_at, ?, identifier, content_type, payload, headers, system_meta,
                   parent_id, root_id
            FROM item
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
            FROM item
            RETURNING task_id
        )
        SELECT id FROM item
        """;

    /** Single-RTT multi-item plain append CTE with inline relative delay/TTL computation. */
    static final String SQL_PUSH_SIMPLE_BATCH = """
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
                COALESCE(
                    u.rat,
                    CASE WHEN u.delay_us IS NOT NULL AND u.delay_us > 0
                         THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                         ELSE ctx.ts_now END
                )                                                                                   AS run_at,
                COALESCE(
                    u.eat,
                    CASE WHEN u.ttl_us IS NOT NULL
                         THEN ctx.ts_now + (u.ttl_us * interval '1 microsecond')
                         ELSE NULL::timestamptz END
                )                                                                                   AS expires_at
            FROM ctx,
                 unnest(?, ?, ?, ?::jsonb[], ?::jsonb[], ?, ?, ?, ?, ?, ?, ?)
                 WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, ord)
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

    /**
     * Single-RTT batched {@code dedupKey} push CTE (input {@code dedup_key}s are pre-deduplicated in Java).
     * Inserts into {@code run_queue} in canonical {@code dedup_key} order to prevent speculative-insert deadlocks,
     * inserts {@code task_body} only for newly inserted rows, and looks up pre-existing {@code task_id}s via
     * {@code run_queue_dedup_uq}.
     */
    static final String SQL_PUSH_DEDUP_BATCH = """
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
                u.dkey                                                                              AS dedup_key,
                COALESCE(u.ctype, 'bin')                                                            AS content_type,
                u.payload                                                                           AS payload,
                COALESCE(u.hdrs, '{}'::jsonb)                                                       AS headers,
                COALESCE(u.smeta, '{}'::jsonb)                                                      AS system_meta,
                u.parent_id                                                                         AS parent_id,
                u.root_id                                                                           AS root_id,
                COALESCE(u.prio, 0::smallint)                                                       AS priority,
                COALESCE(
                    u.rat,
                    CASE WHEN u.delay_us IS NOT NULL AND u.delay_us > 0
                         THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                         ELSE ctx.ts_now END
                )                                                                                   AS run_at,
                COALESCE(
                    u.eat,
                    CASE WHEN u.ttl_us IS NOT NULL
                         THEN ctx.ts_now + (u.ttl_us * interval '1 microsecond')
                         ELSE NULL::timestamptz END
                )                                                                                   AS expires_at
            FROM ctx,
                 unnest(?, ?, ?, ?, ?::jsonb[], ?::jsonb[], ?, ?, ?, ?, ?, ?, ?)
                 WITH ORDINALITY AS u(ident, dkey, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, ord)
        ),
        ins_queue AS (
            INSERT INTO varde.run_queue (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, expires_at
            )
            SELECT
                id, created_at, ?, lane_shard, identifier,
                dedup_key, false,
                CASE WHEN run_at <= created_at THEN 0::smallint ELSE 2::smallint END,
                priority, run_at, expires_at
            FROM items
            ORDER BY dedup_key ASC
            ON CONFLICT (topic_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING
            RETURNING task_id, dedup_key
        ),
        ins_body AS (
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            )
            SELECT i.id, i.created_at, ?, i.identifier, i.content_type, i.payload, i.headers, i.system_meta,
                   i.parent_id, i.root_id
            FROM items i
            JOIN ins_queue q ON q.task_id = i.id
            RETURNING id
        )
        SELECT
            i.idx,
            COALESCE(iq.task_id, existing.task_id, 0::bigint) AS task_id,
            (iq.task_id IS NOT NULL) AS inserted
        FROM items i
        LEFT JOIN ins_queue iq ON iq.task_id = i.id
        LEFT JOIN varde.run_queue existing
               ON iq.task_id IS NULL
              AND existing.topic_id = ?
              AND existing.dedup_key = i.dedup_key
              AND existing.dedup_key IS NOT NULL
        ORDER BY i.idx
        """;

    /**
     * Single-RTT batched {@code COALESCE} upsert CTE (input identifiers are pre-collapsed in Java).
     * Upserts {@code run_queue} in canonical ascending {@code identifier} order to avoid cross-transaction
     * deadlocks, inserts {@code task_body} for newly enqueued rows ({@code uq.task_id = i.id}), and updates
     * {@code task_body} via partition-pruned PK lookup for coalesced rows ({@code uq.task_id <> i.id}).
     */
    static final String SQL_PUSH_COALESCE_BATCH = """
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
                COALESCE(
                    LEAST(
                        u.rat,
                        CASE WHEN u.delay_us IS NOT NULL
                             THEN ctx.ts_now + (u.delay_us * interval '1 microsecond')
                             ELSE NULL::timestamptz END
                    ),
                    ctx.ts_now
                )                                                                                   AS run_at,
                COALESCE(
                    u.eat,
                    CASE WHEN u.ttl_us IS NOT NULL
                         THEN ctx.ts_now + (u.ttl_us * interval '1 microsecond')
                         ELSE NULL::timestamptz END
                )                                                                                   AS expires_at
            FROM ctx,
                 unnest(?, ?, ?, ?::jsonb[], ?::jsonb[], ?, ?, ?, ?, ?, ?, ?)
                 WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, ord)
        ),
        upsert_queue AS (
            INSERT INTO varde.run_queue AS q (
                task_id, created_at, topic_id, lane_shard, identifier,
                dedup_key, coalescable, state, priority, run_at, expires_at
            )
            SELECT
                i.id, i.created_at, ?, i.lane_shard, i.identifier,
                NULL, true,
                CASE WHEN i.run_at <= i.created_at THEN 0::smallint ELSE 2::smallint END,
                i.priority, i.run_at, i.expires_at
            FROM items i
            ORDER BY i.identifier ASC
            ON CONFLICT (topic_id, identifier) WHERE coalescable AND claims = 0 AND state IN (0, 2)
            DO UPDATE SET
                priority   = GREATEST(q.priority, EXCLUDED.priority),
                run_at     = LEAST(q.run_at, EXCLUDED.run_at),
                state      = CASE WHEN LEAST(q.run_at, EXCLUDED.run_at) <= EXCLUDED.created_at THEN 0::smallint ELSE 2::smallint END,
                expires_at = EXCLUDED.expires_at
            RETURNING q.task_id, q.created_at, q.identifier
        ),
        ins_body AS (
            INSERT INTO varde.task_body (
                id, created_at, topic_id, identifier, content_type, payload, headers, system_meta,
                parent_id, root_id
            )
            SELECT i.id, i.created_at, ?, i.identifier, i.content_type, i.payload, i.headers, i.system_meta,
                   i.parent_id, i.root_id
            FROM items i
            JOIN upsert_queue uq ON uq.identifier = i.identifier AND uq.task_id = i.id
            RETURNING id
        ),
        upd_body AS (
            UPDATE varde.task_body b
            SET content_type = i.content_type,
                payload      = i.payload,
                headers      = i.headers,
                system_meta  = i.system_meta,
                parent_id    = COALESCE(i.parent_id, b.parent_id),
                root_id      = COALESCE(i.root_id, b.root_id)
            FROM items i
            JOIN upsert_queue uq ON uq.identifier = i.identifier AND uq.task_id <> i.id
            WHERE b.created_at = uq.created_at
              AND b.id = uq.task_id
            RETURNING b.id
        )
        SELECT i.idx, uq.task_id, (uq.task_id = i.id) AS inserted
        FROM items i
        JOIN upsert_queue uq ON uq.identifier = i.identifier
        ORDER BY i.idx
        """;

    private static final int KIND_APPEND = 0;
    private static final int KIND_DEDUP = 1;
    private static final int KIND_COALESCE = 2;

    private final DbClock clock;

    TaskPusher(DbClock clock) {
        this.clock = clock;
    }

    /**
     * True when {@link #pushBatch} writes {@code items} with exactly one data-modifying statement (all
     * items are of one kind: plain appends, {@code dedupKey} pushes or {@code COALESCE} pushes), so the
     * push is atomic on its own and may run with {@code autoCommit = true}. The rare dedup race lookup that
     * may follow is read-only.
     */
    static boolean isSingleStatement(List<EncodedPush> items) {
        if (items.isEmpty()) {
            return false;
        }
        int kind = kindOf(items.getFirst());
        for (int i = 1; i < items.size(); i++) {
            if (kindOf(items.get(i)) != kind) {
                return false;
            }
        }
        return true;
    }

    private static int kindOf(EncodedPush item) {
        if (item.dedupKey() != null) {
            return KIND_DEDUP;
        }
        return item.coalescable() ? KIND_COALESCE : KIND_APPEND;
    }

    List<PushResult> pushBatch(Connection conn, short topicId, List<EncodedPush> items) throws SQLException {
        if (items.isEmpty()) {
            return List.of();
        }
        long offsetMicros = clock.offsetMicros();

        // Fast path: single plain append (no JDBC Array allocations)
        if (items.size() == 1) {
            EncodedPush only = items.getFirst();
            if (only.dedupKey() == null && !only.coalescable()) {
                return List.of(pushSingleAppend(conn, topicId, only, offsetMicros));
            }
        }

        // Partition into plain appends, dedup pushes, and coalesce pushes (preserving first-seen partition order)
        List<IndexedItem> appends = null;
        List<IndexedItem> dedups = null;
        List<IndexedItem> coalesces = null;
        int[] kindOrder = new int[3];
        int kindCount = 0;

        for (int i = 0; i < items.size(); i++) {
            EncodedPush item = items.get(i);
            if (item.dedupKey() != null) {
                if (dedups == null) {
                    dedups = new ArrayList<>();
                    kindOrder[kindCount++] = KIND_DEDUP;
                }
                dedups.add(new IndexedItem(i, item));
            } else if (item.coalescable()) {
                if (coalesces == null) {
                    coalesces = new ArrayList<>();
                    kindOrder[kindCount++] = KIND_COALESCE;
                }
                coalesces.add(new IndexedItem(i, item));
            } else {
                if (appends == null) {
                    appends = new ArrayList<>();
                    kindOrder[kindCount++] = KIND_APPEND;
                }
                appends.add(new IndexedItem(i, item));
            }
        }

        // Pure plain-append batch fast path (avoids intermediate IndexedItem wrapper allocation overhead)
        if (kindCount == 1 && kindOrder[0] == KIND_APPEND) {
            return pushSimpleBatch(conn, topicId, items, offsetMicros);
        }

        PushResult[] results = new PushResult[items.size()];
        for (int k = 0; k < kindCount; k++) {
            switch (kindOrder[k]) {
                case KIND_APPEND -> {
                    List<IndexedItem> part = java.util.Objects.requireNonNull(appends);
                    if (part.size() == 1) {
                        IndexedItem single = part.getFirst();
                        results[single.originalIdx()] = pushSingleAppend(conn, topicId, single.item(), offsetMicros);
                    } else {
                        List<EncodedPush> raw = new ArrayList<>(part.size());
                        for (IndexedItem ii : part) {
                            raw.add(ii.item());
                        }
                        List<PushResult> sub = pushSimpleBatch(conn, topicId, raw, offsetMicros);
                        for (int j = 0; j < part.size(); j++) {
                            results[part.get(j).originalIdx()] = sub.get(j);
                        }
                    }
                }
                case KIND_DEDUP -> pushDedupBatch(conn, topicId, java.util.Objects.requireNonNull(dedups), offsetMicros, results);
                case KIND_COALESCE -> pushCoalesceBatch(conn, topicId, java.util.Objects.requireNonNull(coalesces), offsetMicros, results);
                default -> throw new AssertionError("Unknown push partition kind: " + kindOrder[k]);
            }
        }
        return Arrays.asList(results);
    }

    /** Scalar single-item append CTE (1 RTT, zero {@code conn.createArrayOf} calls). */
    private static PushResult pushSingleAppend(
        Connection conn,
        short topicId,
        EncodedPush e,
        long offsetMicros
    ) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SQL_PUSH_SINGLE_APPEND)) {
            ps.setLong(1, offsetMicros);
            ps.setShort(2, topicId);
            ps.setString(3, e.identifier());
            ps.setString(4, e.contentType());
            if (e.payload() != null) {
                ps.setBytes(5, e.payload());
            } else {
                ps.setNull(5, Types.BINARY);
            }
            ps.setString(6, e.headersJson());
            ps.setString(7, e.systemMetaJson());
            setNullableLong(ps, 8, e.parentId());
            setNullableLong(ps, 9, e.rootId());
            ps.setShort(10, e.priority());
            setNullableTimestamp(ps, 11, e.runAt());
            setNullableLong(ps, 12, e.delayMicros());
            setNullableTimestamp(ps, 13, e.expiresAt());
            setNullableLong(ps, 14, e.ttlMicros());
            ps.setShort(15, topicId);
            ps.setShort(16, topicId);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return new PushResult(rs.getLong(1), PushResult.Status.ENQUEUED);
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
        @Nullable Long[] delayMicros = new @Nullable Long[n];
        @Nullable Timestamp[] expiresAts = new @Nullable Timestamp[n];
        @Nullable Long[] ttlMicros = new @Nullable Long[n];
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
            delayMicros[i] = e.delayMicros();
            expiresAts[i] = e.expiresAt() != null ? Timestamp.from(e.expiresAt()) : null;
            ttlMicros[i] = e.ttlMicros();
            parentIds[i] = e.parentId();
            rootIds[i] = e.rootId();
        }

        try (PreparedStatement ps = conn.prepareStatement(SQL_PUSH_SIMPLE_BATCH)) {
            ps.setLong(1, offsetMicros);
            ps.setShort(2, topicId);
            ps.setArray(3, conn.createArrayOf("text", identifiers));
            ps.setArray(4, conn.createArrayOf("text", contentTypes));
            ps.setArray(5, conn.createArrayOf("bytea", payloads));
            ps.setArray(6, conn.createArrayOf("text", headers));
            ps.setArray(7, conn.createArrayOf("text", systemMetas));
            ps.setArray(8, conn.createArrayOf("int2", priorities));
            ps.setArray(9, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(10, conn.createArrayOf("bigint", delayMicros));
            ps.setArray(11, conn.createArrayOf("timestamptz", expiresAts));
            ps.setArray(12, conn.createArrayOf("bigint", ttlMicros));
            ps.setArray(13, conn.createArrayOf("bigint", parentIds));
            ps.setArray(14, conn.createArrayOf("bigint", rootIds));
            ps.setShort(15, topicId);
            ps.setShort(16, topicId);

            List<PushResult> results = new ArrayList<>(n);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    results.add(new PushResult(rs.getLong(2), PushResult.Status.ENQUEUED));
                }
            }
            return results;
        }
    }

    /** Batched {@code dedupKey} push with deterministic in-batch deduplication (1 RTT in the common case). */
    private static void pushDedupBatch(
        Connection conn,
        short topicId,
        List<IndexedItem> items,
        long offsetMicros,
        PushResult[] results
    ) throws SQLException {
        Map<String, DedupGroup> byKey = new LinkedHashMap<>();
        for (IndexedItem ii : items) {
            String key = java.util.Objects.requireNonNull(ii.item().dedupKey());
            DedupGroup existing = byKey.get(key);
            if (existing == null) {
                byKey.put(key, new DedupGroup(ii.originalIdx(), ii.item()));
            } else {
                existing.duplicateIndices.add(ii.originalIdx());
            }
        }

        List<DedupGroup> groups = new ArrayList<>(byKey.values());
        int n = groups.size();
        String[] identifiers = new String[n];
        String[] dedupKeys = new String[n];
        String[] contentTypes = new String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        String[] headers = new String[n];
        String[] systemMetas = new String[n];
        Short[] priorities = new Short[n];
        @Nullable Timestamp[] runAts = new @Nullable Timestamp[n];
        @Nullable Long[] delayMicros = new @Nullable Long[n];
        @Nullable Timestamp[] expiresAts = new @Nullable Timestamp[n];
        @Nullable Long[] ttlMicros = new @Nullable Long[n];
        @Nullable Long[] parentIds = new @Nullable Long[n];
        @Nullable Long[] rootIds = new @Nullable Long[n];

        for (int i = 0; i < n; i++) {
            EncodedPush e = groups.get(i).winner;
            identifiers[i] = e.identifier();
            dedupKeys[i] = java.util.Objects.requireNonNull(e.dedupKey());
            contentTypes[i] = e.contentType();
            payloads[i] = e.payload();
            headers[i] = e.headersJson();
            systemMetas[i] = e.systemMetaJson();
            priorities[i] = e.priority();
            runAts[i] = e.runAt() != null ? Timestamp.from(e.runAt()) : null;
            delayMicros[i] = e.delayMicros();
            expiresAts[i] = e.expiresAt() != null ? Timestamp.from(e.expiresAt()) : null;
            ttlMicros[i] = e.ttlMicros();
            parentIds[i] = e.parentId();
            rootIds[i] = e.rootId();
        }

        long[] resolvedIds = new long[n];
        boolean[] insertedFlags = new boolean[n];
        List<Integer> missingLookupIndices = null;

        try (PreparedStatement ps = conn.prepareStatement(SQL_PUSH_DEDUP_BATCH)) {
            ps.setLong(1, offsetMicros);
            ps.setShort(2, topicId);
            ps.setArray(3, conn.createArrayOf("text", identifiers));
            ps.setArray(4, conn.createArrayOf("text", dedupKeys));
            ps.setArray(5, conn.createArrayOf("text", contentTypes));
            ps.setArray(6, conn.createArrayOf("bytea", payloads));
            ps.setArray(7, conn.createArrayOf("text", headers));
            ps.setArray(8, conn.createArrayOf("text", systemMetas));
            ps.setArray(9, conn.createArrayOf("int2", priorities));
            ps.setArray(10, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(11, conn.createArrayOf("bigint", delayMicros));
            ps.setArray(12, conn.createArrayOf("timestamptz", expiresAts));
            ps.setArray(13, conn.createArrayOf("bigint", ttlMicros));
            ps.setArray(14, conn.createArrayOf("bigint", parentIds));
            ps.setArray(15, conn.createArrayOf("bigint", rootIds));
            ps.setShort(16, topicId);
            ps.setShort(17, topicId);
            ps.setShort(18, topicId);

            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int idx = rs.getInt(1) - 1;
                    long taskId = rs.getLong(2);
                    boolean inserted = rs.getBoolean(3);
                    resolvedIds[idx] = taskId;
                    insertedFlags[idx] = inserted;
                    if (!inserted && taskId == 0L) {
                        if (missingLookupIndices == null) {
                            missingLookupIndices = new ArrayList<>();
                        }
                        missingLookupIndices.add(idx);
                    }
                }
            }
        }

        // Rare concurrent race fallback: a peer tx committed the same dedupKey after our statement snapshot started.
        // Re-read those specific keys in a fresh READ COMMITTED snapshot.
        if (missingLookupIndices != null) {
            String[] lookupKeys = new String[missingLookupIndices.size()];
            for (int i = 0; i < missingLookupIndices.size(); i++) {
                lookupKeys[i] = dedupKeys[missingLookupIndices.get(i)];
            }
            Map<String, Long> found = new HashMap<>();
            String lookupSql = """
                SELECT dedup_key, task_id
                FROM varde.run_queue
                WHERE topic_id = ?
                  AND dedup_key = ANY(?)
                  AND dedup_key IS NOT NULL
                """;
            try (PreparedStatement ps = conn.prepareStatement(lookupSql)) {
                ps.setShort(1, topicId);
                ps.setArray(2, conn.createArrayOf("text", lookupKeys));
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        found.put(rs.getString(1), rs.getLong(2));
                    }
                }
            }
            for (int idx : missingLookupIndices) {
                Long existingId = found.get(dedupKeys[idx]);
                if (existingId != null) {
                    resolvedIds[idx] = existingId;
                }
            }
        }

        for (int i = 0; i < n; i++) {
            DedupGroup g = groups.get(i);
            long id = resolvedIds[i];
            results[g.winnerOriginalIdx] = new PushResult(
                id,
                insertedFlags[i] ? PushResult.Status.ENQUEUED : PushResult.Status.DEDUPLICATED
            );
            for (int dupIdx : g.duplicateIndices) {
                results[dupIdx] = new PushResult(id, PushResult.Status.DEDUPLICATED);
            }
        }
    }

    /** Batched {@code COALESCE} push with in-batch identifier pre-collapse (1 RTT). */
    private static void pushCoalesceBatch(
        Connection conn,
        short topicId,
        List<IndexedItem> items,
        long offsetMicros,
        PushResult[] results
    ) throws SQLException {
        Map<String, CoalesceGroup> byIdent = new LinkedHashMap<>();
        for (IndexedItem ii : items) {
            EncodedPush e = ii.item();
            CoalesceGroup g = byIdent.get(e.identifier());
            if (g == null) {
                byIdent.put(e.identifier(), new CoalesceGroup(ii.originalIdx(), e));
            } else {
                g.merge(ii.originalIdx(), e);
            }
        }

        List<CoalesceGroup> groups = new ArrayList<>(byIdent.values());
        int n = groups.size();
        String[] identifiers = new String[n];
        String[] contentTypes = new String[n];
        byte[] @Nullable [] payloads = new byte[n][];
        String[] headers = new String[n];
        String[] systemMetas = new String[n];
        Short[] priorities = new Short[n];
        @Nullable Timestamp[] runAts = new @Nullable Timestamp[n];
        @Nullable Long[] delayMicros = new @Nullable Long[n];
        @Nullable Timestamp[] expiresAts = new @Nullable Timestamp[n];
        @Nullable Long[] ttlMicros = new @Nullable Long[n];
        @Nullable Long[] parentIds = new @Nullable Long[n];
        @Nullable Long[] rootIds = new @Nullable Long[n];

        for (int i = 0; i < n; i++) {
            CoalesceGroup g = groups.get(i);
            EncodedPush latest = g.latest;
            identifiers[i] = latest.identifier();
            contentTypes[i] = latest.contentType();
            payloads[i] = latest.payload();
            headers[i] = latest.headersJson();
            systemMetas[i] = latest.systemMetaJson();
            priorities[i] = g.maxPriority;
            runAts[i] = g.minAbsRunAt != null ? Timestamp.from(g.minAbsRunAt) : null;
            delayMicros[i] = g.minRelDelayMicros;
            expiresAts[i] = latest.expiresAt() != null ? Timestamp.from(latest.expiresAt()) : null;
            ttlMicros[i] = latest.ttlMicros();
            parentIds[i] = g.lastNonNullParentId;
            rootIds[i] = g.lastNonNullRootId;
        }

        try (PreparedStatement ps = conn.prepareStatement(SQL_PUSH_COALESCE_BATCH)) {
            ps.setLong(1, offsetMicros);
            ps.setShort(2, topicId);
            ps.setArray(3, conn.createArrayOf("text", identifiers));
            ps.setArray(4, conn.createArrayOf("text", contentTypes));
            ps.setArray(5, conn.createArrayOf("bytea", payloads));
            ps.setArray(6, conn.createArrayOf("text", headers));
            ps.setArray(7, conn.createArrayOf("text", systemMetas));
            ps.setArray(8, conn.createArrayOf("int2", priorities));
            ps.setArray(9, conn.createArrayOf("timestamptz", runAts));
            ps.setArray(10, conn.createArrayOf("bigint", delayMicros));
            ps.setArray(11, conn.createArrayOf("timestamptz", expiresAts));
            ps.setArray(12, conn.createArrayOf("bigint", ttlMicros));
            ps.setArray(13, conn.createArrayOf("bigint", parentIds));
            ps.setArray(14, conn.createArrayOf("bigint", rootIds));
            ps.setShort(15, topicId);
            ps.setShort(16, topicId);

            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    int idx = rs.getInt(1) - 1;
                    long taskId = rs.getLong(2);
                    boolean inserted = rs.getBoolean(3);
                    CoalesceGroup g = groups.get(idx);
                    results[g.firstOriginalIdx] = new PushResult(
                        taskId,
                        inserted ? PushResult.Status.ENQUEUED : PushResult.Status.COALESCED
                    );
                    for (int dupIdx : g.mergedIndices) {
                        results[dupIdx] = new PushResult(taskId, PushResult.Status.COALESCED);
                    }
                }
            }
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

    private record IndexedItem(int originalIdx, EncodedPush item) {}

    private static final class DedupGroup {
        final int winnerOriginalIdx;
        final EncodedPush winner;
        final List<Integer> duplicateIndices = new ArrayList<>();

        DedupGroup(int winnerOriginalIdx, EncodedPush winner) {
            this.winnerOriginalIdx = winnerOriginalIdx;
            this.winner = winner;
        }
    }

    private static final class CoalesceGroup {
        final int firstOriginalIdx;
        final List<Integer> mergedIndices = new ArrayList<>();
        EncodedPush latest;
        short maxPriority;
        @Nullable Instant minAbsRunAt;
        @Nullable Long minRelDelayMicros;
        @Nullable Long lastNonNullParentId;
        @Nullable Long lastNonNullRootId;

        CoalesceGroup(int firstOriginalIdx, EncodedPush first) {
            this.firstOriginalIdx = firstOriginalIdx;
            this.latest = first;
            this.maxPriority = first.priority();
            this.lastNonNullParentId = first.parentId();
            this.lastNonNullRootId = first.rootId();
            absorbRunAt(first);
        }

        void merge(int originalIdx, EncodedPush next) {
            mergedIndices.add(originalIdx);
            latest = next;
            if (next.priority() > maxPriority) {
                maxPriority = next.priority();
            }
            if (next.parentId() != null) {
                lastNonNullParentId = next.parentId();
            }
            if (next.rootId() != null) {
                lastNonNullRootId = next.rootId();
            }
            absorbRunAt(next);
        }

        private void absorbRunAt(EncodedPush item) {
            if (item.runAt() != null) {
                if (minAbsRunAt == null || item.runAt().isBefore(minAbsRunAt)) {
                    minAbsRunAt = item.runAt();
                }
            } else {
                long rel = item.delayMicros() != null && item.delayMicros() > 0L ? item.delayMicros() : 0L;
                if (minRelDelayMicros == null || rel < minRelDelayMicros) {
                    minRelDelayMicros = rel;
                }
            }
        }
    }
}
