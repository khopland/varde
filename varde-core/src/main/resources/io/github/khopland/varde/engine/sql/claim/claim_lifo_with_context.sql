WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
),
ctx AS (
    SELECT
        t.ordering,
        t.block_lane_on_dead_letter,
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
        WHERE (SELECT c.can_claim AND c.ordering = 2 FROM ctx c)
          AND q2.topic_id = ?
          AND q2.state = 0
          AND q2.cancel_requested_at IS NOT NULL
        ORDER BY q2.priority DESC, q2.task_id DESC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    )
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
),
ins_cancelled AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT c.task_id, c.created_at, (SELECT tx_now FROM ts), c.topic_id, c.identifier, 2, c.claims, c.failures
    FROM cancelled c
),
%s,
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT c.can_claim AND c.ordering = 2 FROM ctx c)
      AND q.topic_id = ?
      AND q.state = 0
      AND q.lane_shard IS NULL
      AND q.cancel_requested_at IS NULL
    ORDER BY q.priority DESC, q.task_id DESC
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
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures
)
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id,
       NULL::boolean AS block_dl, NULL::timestamptz AS tx_now, NULL::smallint AS redirect_ordering
FROM claimed c
JOIN varde.task_body b ON b.created_at = c.created_at AND b.id = c.task_id
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
       ctx.block_lane_on_dead_letter, ts.tx_now, ctx.ordering
FROM ctx, ts
WHERE ctx.can_claim AND ctx.ordering <> 2
