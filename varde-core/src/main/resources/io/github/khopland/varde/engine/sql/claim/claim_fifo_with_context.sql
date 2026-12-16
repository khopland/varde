WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
),
ctx AS (
    SELECT
        t.ordering,
        t.block_lane_on_dead_letter,
        (t.succeeded_retention_days > 0) AS record_succeeded,
        (t.cancelled_retention_days > 0) AS record_cancelled,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
        )) AS can_claim
    FROM varde.topic t
    WHERE t.id = ?
),
cancelled AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id IN (
        SELECT q2.task_id
        FROM varde.run_queue q2
        WHERE (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
          AND q2.topic_id = ?
          AND q2.state = 0
          AND q2.cancel_requested_at IS NOT NULL
        ORDER BY q2.priority DESC, q2.task_id ASC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    )
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
ins_cancelled AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT c.task_id, c.created_at, (SELECT tx_now FROM ts), c.topic_id, c.identifier, 2, c.claims, c.failures,
           c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
    FROM cancelled c
    WHERE (SELECT ctx.record_cancelled FROM ctx)
),
%s,
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
      AND q.topic_id = ?
      AND q.state = 0
      AND q.lane_shard IS NULL
      AND q.cancel_requested_at IS NULL
    ORDER BY q.priority DESC, q.task_id ASC
    LIMIT ?
    FOR UPDATE SKIP LOCKED
),
claimed AS (
    UPDATE varde.run_queue q
    SET state            = 1,
        node_id          = ?,
        claims           = q.claims + 1,
        progress         = NULL,
        progress_message = NULL,
        progress_at      = NULL
    WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id,
              (q.batch_id IS NOT NULL) AS in_batch
)
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id, c.in_batch,
       NULL::boolean AS block_dl, NULL::timestamptz AS tx_now, NULL::smallint AS redirect_ordering,
       NULL::boolean AS record_succeeded
FROM claimed c
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint, NULL::boolean,
       ctx.block_lane_on_dead_letter, ts.tx_now, ctx.ordering, ctx.record_succeeded
FROM ctx, ts
WHERE ctx.can_claim AND (ctx.ordering <> 0 OR ctx.record_succeeded)
