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
uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
locked AS MATERIALIZED (
    SELECT q.ctid AS tid
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
gate AS (
    SELECT ((SELECT count(*) FROM locked) = ?) AS ok
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE (SELECT g.ok FROM gate g)
      AND q.ctid = ANY (ARRAY(SELECT l.tid FROM locked l))
      AND q.node_id = ?
      AND q.state   = 1
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
del_stats AS (
    SELECT count(*)::int AS done_count FROM del
),
cancelled AS (
    DELETE FROM varde.run_queue q
    WHERE q.task_id IN (
        SELECT q2.task_id
        FROM varde.run_queue q2
        WHERE (SELECT g.ok FROM gate g)
          AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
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
ins_outcomes AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
           d.topic_id, d.identifier, 1, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id
    FROM del d
    WHERE (SELECT c.record_succeeded FROM ctx c)
    UNION ALL
    SELECT c.task_id, c.created_at, (SELECT tx_now FROM ts),
           c.topic_id, c.identifier, 2, c.claims, c.failures,
           c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
    FROM cancelled c
    WHERE (SELECT ctx.record_cancelled FROM ctx)
),
%s,
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT g.ok FROM gate g)
      AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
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
SELECT NULL::bigint AS task_id, NULL::timestamptz AS created_at, NULL::text AS identifier,
       NULL::int AS claims, NULL::int AS failures,
       NULL::text AS content_type, NULL::bytea AS payload, NULL::jsonb AS headers,
       NULL::jsonb AS system_meta, NULL::bigint AS parent_id, NULL::bigint AS root_id, NULL::boolean AS in_batch,
       ds.done_count, c.ordering, c.block_lane_on_dead_letter, c.can_claim, ts.tx_now,
       c.record_succeeded
FROM del_stats ds
CROSS JOIN ts
LEFT JOIN ctx c ON true
UNION ALL
SELECT cl.task_id, cl.created_at, cl.identifier, cl.claims, cl.failures,
       cl.content_type, cl.payload, cl.headers, cl.system_meta, cl.parent_id, cl.root_id, cl.in_batch,
       NULL::int, NULL::smallint, NULL::boolean, NULL::boolean, NULL::timestamptz,
       NULL::boolean
FROM claimed cl
