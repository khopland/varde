WITH ctx AS (
    -- No row when the topic is gone: the statement then changes nothing and the caller resolves the name again
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now,
           (t.ordering = 1) AS is_singular,
           (t.ordering = 2) AS is_fair,
           (t.cancelled_retention_days > 0) AS record_cancelled,
           t.id AS topic_id,
           t.replaceable
    FROM varde.topic t
    WHERE t.id = ?
),
items AS MATERIALIZED (
    SELECT
        u.ord::int                                                                          AS idx,
        nextval('varde.task_id_seq')                                                        AS id,
        ctx.ts_now                                                                          AS created_at,
        u.ident                                                                             AS identifier,
        CASE WHEN ctx.is_singular THEN (hashtext(u.ident) & 63)::smallint
             WHEN ctx.is_fair THEN (hashtext(COALESCE(u.smeta ->> 'fairness_key', u.ident)) & 63)::smallint
             ELSE NULL::smallint END                                                        AS lane_shard,
        CASE WHEN ctx.is_fair THEN COALESCE(u.smeta ->> 'fairness_key', u.ident) END        AS fairness_key,
        COALESCE(u.ctype, 'bin')                                                            AS content_type,
        u.payload                                                                           AS payload,
        u.hdrs                                                                              AS headers,
        u.smeta                                                                             AS system_meta,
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
        )                                                                                   AS expires_at,
        COALESCE(u.suspended, false)                                                        AS suspended,
        u.suspend_reason                                                                    AS suspend_reason
    FROM ctx,
         unnest(?::text[], ?::text[], ?::bytea[], ?::jsonb[], ?::jsonb[], ?::int2[], ?::timestamptz[], ?::bigint[],
                ?::timestamptz[], ?::bigint[], ?::bigint[], ?::bigint[], ?::boolean[], ?::text[])
         WITH ORDINALITY AS u(ident, ctype, payload, hdrs, smeta, prio, rat, delay_us, eat, ttl_us, parent_id, root_id, suspended, suspend_reason, ord)
),
-- A replaceable topic's tasks are in run_queue_waiting_ident_idx; on any other topic only one branch runs, and
-- it scans the topic's non-active tasks. REPLACE clears READY (0), SCHEDULED (2), SUSPENDED (3), and
-- dead letters for the same identifier; REPLACE_WAITING only READY and SCHEDULED.
waiting AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = ?
      AND q.identifier = ANY (SELECT i.identifier FROM items i)
      AND q.replaceable
      AND q.state IN ({{states}})
      AND (SELECT replaceable FROM ctx)
    UNION ALL
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = (SELECT topic_id FROM ctx)
      AND q.identifier = ANY (SELECT i.identifier FROM items i)
      AND q.state IN ({{states}})
      AND NOT (SELECT replaceable FROM ctx)
),
superseded_lock AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.task_id = ANY (ARRAY(SELECT w.task_id FROM waiting w))
      AND q.state IN ({{states}})
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
superseded AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id = ANY (ARRAY(SELECT sl.task_id FROM superseded_lock sl))
      AND q.state IN ({{states}})
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
dead_lock AS MATERIALIZED (
    SELECT d.task_id
    FROM varde.dead_letter d
    WHERE d.topic_id = ?
      AND d.identifier = ANY (SELECT i.identifier FROM items i)
      AND {{dead_letters}}
      AND EXISTS (SELECT 1 FROM ctx)
    ORDER BY d.task_id ASC
    FOR UPDATE OF d
),
dead_cleared AS (
    DELETE FROM varde.dead_letter d
    WHERE d.task_id = ANY (ARRAY(SELECT dl.task_id FROM dead_lock dl))
    RETURNING d.task_id, d.created_at, d.topic_id, d.identifier, d.claims, d.failures,
              d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id,
              d.last_error
),
ins_superseded AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT s.task_id, s.created_at, (SELECT ts_now FROM ctx),
           s.topic_id, s.identifier, 2, s.claims, s.failures, s.last_error,
           s.content_type, s.payload, s.headers, s.system_meta, s.parent_id, s.root_id, s.batch_id
    FROM (
        SELECT task_id, created_at, topic_id, identifier, claims, failures, NULL::text AS last_error,
               content_type, payload, headers, system_meta, parent_id, root_id, batch_id
        FROM superseded
        UNION ALL
        SELECT task_id, created_at, topic_id, identifier, claims, failures, last_error,
               content_type, payload, headers, system_meta, parent_id, root_id, batch_id
        FROM dead_cleared
    ) s
    WHERE (SELECT record_cancelled FROM ctx)
),
-- Batch members only: plain tasks have no batch_id, so this updates nothing for them
batch_lock AS (
    SELECT b.batch_id
    FROM varde.task_batch b
    WHERE b.batch_id IN (SELECT y.batch_id FROM superseded y WHERE y.batch_id IS NOT NULL)
    ORDER BY b.batch_id
    FOR UPDATE
),
batch_counts AS (
    UPDATE varde.task_batch b
    SET cancelled_count = b.cancelled_count + x.n,
        pending_count = b.pending_count - x.n
    FROM batch_lock bl
    JOIN (SELECT y.batch_id, count(*)::int AS n FROM superseded y WHERE y.batch_id IS NOT NULL GROUP BY y.batch_id) x
      ON x.batch_id = bl.batch_id
    WHERE b.batch_id = bl.batch_id
    RETURNING b.batch_id, b.state, b.pending_count
),
ins_queue AS (
    INSERT INTO varde.run_queue (
        task_id, created_at, topic_id, lane_shard, fairness_key, identifier,
        dedup_key, coalescable, replaceable, state, priority, run_at, expires_at,
        content_type, payload, headers, system_meta, parent_id, root_id, suspend_reason
    )
    SELECT
        i.id, i.created_at, ?, i.lane_shard, i.fairness_key, i.identifier,
        NULL, false, (SELECT replaceable FROM ctx),
        CASE WHEN i.suspended THEN 3::smallint WHEN i.run_at <= i.created_at THEN 0::smallint ELSE 2::smallint END,
        i.priority, i.run_at, i.expires_at,
        i.content_type, i.payload, i.headers, i.system_meta, i.parent_id, i.root_id,
        CASE WHEN i.suspended THEN i.suspend_reason ELSE NULL END
    FROM items i
    RETURNING task_id
)
SELECT i.idx, i.id, ARRAY(SELECT bc.batch_id FROM batch_counts bc WHERE bc.state = 1 AND bc.pending_count = 0) AS ready_batches
FROM items i
JOIN ins_queue q ON q.task_id = i.id
ORDER BY i.idx
