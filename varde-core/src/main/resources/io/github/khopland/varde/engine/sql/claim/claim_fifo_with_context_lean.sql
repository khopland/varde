WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
),
ctx AS (
    SELECT
        t.ordering,
        t.block_lane_on_dead_letter,
        (t.succeeded_retention_days > 0) AS record_succeeded,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
        )) AS can_claim,
        NOT EXISTS (
            SELECT 1 FROM varde.run_queue q2
            WHERE q2.topic_id = t.id
              AND q2.state = 0
              AND q2.cancel_requested_at IS NOT NULL
        ) AS no_cancels
    FROM varde.topic t
    WHERE t.id = ?
),
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT c.can_claim AND c.ordering = 0 AND c.no_cancels FROM ctx c)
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
       NULL::boolean AS needs_cancel_drain, NULL::boolean AS record_succeeded
FROM claimed c
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint, NULL::boolean,
       ctx.block_lane_on_dead_letter, ts.tx_now, ctx.ordering, (NOT ctx.no_cancels), ctx.record_succeeded
FROM ctx, ts
WHERE ctx.can_claim AND (ctx.ordering <> 0 OR NOT ctx.no_cancels OR ctx.record_succeeded)
