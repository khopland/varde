WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
),
ctx AS (
    SELECT
        t.ordering,
        (t.succeeded_retention_days > 0) AS record_succeeded,
        (t.paused_at IS NULL AND EXISTS (
            SELECT 1 FROM varde.node n
            WHERE n.id = ?
              AND n.stopped_at IS NULL
              AND n.expires_at > (clock_timestamp() + (?::bigint * interval '1 microsecond'))
        )) AS can_claim
    FROM varde.topic t
    WHERE t.id = ?
),
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
      AND q.topic_id = ?
      AND q.state = 0
      AND q.lane_shard IS NULL
    ORDER BY q.priority DESC, q.task_id ASC
    LIMIT ?
    FOR UPDATE SKIP LOCKED
),
claimer AS (
    SELECT ?::bigint AS node_id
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
-- A row updated between this statement's snapshot and its lock has a ctid the snapshot cannot see
claimed_moved AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = (SELECT cr.node_id FROM claimer cr),
        claims  = q.claims + 1
    WHERE q.task_id = ANY (ARRAY(
        SELECT p.task_id FROM picked p
        WHERE p.task_id <> ALL (ARRAY(SELECT cp.task_id FROM claimed_in_place cp))
    ))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
claimed AS (
    SELECT * FROM claimed_in_place
    UNION ALL
    SELECT * FROM claimed_moved
)
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id,
       NULL::timestamptz AS tx_now, NULL::smallint AS redirect_ordering,
       NULL::boolean AS record_succeeded
FROM claimed c
UNION ALL
SELECT NULL::bigint, NULL::timestamptz, NULL::text, NULL::int, NULL::int,
       NULL::text, NULL::bytea, NULL::jsonb, NULL::jsonb, NULL::bigint, NULL::bigint,
       ts.tx_now, ctx.ordering, ctx.record_succeeded
FROM ctx, ts
WHERE ctx.can_claim AND (ctx.ordering <> 0 OR ctx.record_succeeded)
