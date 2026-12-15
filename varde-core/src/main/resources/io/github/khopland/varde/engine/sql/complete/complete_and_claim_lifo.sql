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
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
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
          AND (SELECT c.can_claim AND c.ordering = 2 FROM ctx c)
          AND q2.topic_id = ?
          AND q2.state = 0
          AND q2.cancel_requested_at IS NOT NULL
        ORDER BY q2.priority DESC, q2.task_id DESC
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    )
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id
),
ins_outcomes AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures
    )
    SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
           d.topic_id, d.identifier, 1, d.claims, d.failures
    FROM del d
    UNION ALL
    SELECT c.task_id, c.created_at, (SELECT tx_now FROM ts),
           c.topic_id, c.identifier, 2, c.claims, c.failures
    FROM cancelled c
),
%s,
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT g.ok FROM gate g)
      AND (SELECT c.can_claim AND c.ordering = 2 FROM ctx c)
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
SELECT NULL::bigint AS task_id, NULL::timestamptz AS created_at, NULL::text AS identifier,
       NULL::int AS claims, NULL::int AS failures,
       NULL::text AS content_type, NULL::bytea AS payload, NULL::jsonb AS headers,
       NULL::jsonb AS system_meta, NULL::bigint AS parent_id, NULL::bigint AS root_id,
       ds.done_count, c.ordering, c.block_lane_on_dead_letter, c.can_claim, ts.tx_now
FROM del_stats ds
CROSS JOIN ts
LEFT JOIN ctx c ON true
UNION ALL
SELECT cl.task_id, cl.created_at, cl.identifier, cl.claims, cl.failures,
       b.content_type, b.payload, b.headers, b.system_meta, b.parent_id, b.root_id,
       NULL::int, NULL::smallint, NULL::boolean, NULL::boolean, NULL::timestamptz
FROM claimed cl
JOIN varde.task_body b ON b.created_at = cl.created_at AND b.id = cl.task_id
