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
uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
locked AS MATERIALIZED (
    SELECT q.task_id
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
      AND q.task_id = ANY (ARRAY(SELECT l.task_id FROM locked l))
      AND q.node_id = ?
      AND q.state   = 1
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
del_stats AS (
    SELECT count(*)::int AS done_count FROM del
),
ins_outcomes AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, (SELECT tx_now FROM ts),
           d.topic_id, d.identifier, 1, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM del d
    WHERE (SELECT c.record_succeeded FROM ctx c)
),
picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE (SELECT g.ok FROM gate g)
      AND (SELECT c.can_claim AND c.ordering = 0 FROM ctx c)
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
SELECT NULL::bigint AS task_id, NULL::timestamptz AS created_at, NULL::text AS identifier,
       NULL::int AS claims, NULL::int AS failures,
       NULL::text AS content_type, NULL::bytea AS payload, NULL::jsonb AS headers,
       NULL::jsonb AS system_meta, NULL::bigint AS parent_id, NULL::bigint AS root_id,
       ds.done_count, c.ordering, c.can_claim, ts.tx_now,
       c.record_succeeded
FROM del_stats ds
CROSS JOIN ts
LEFT JOIN ctx c ON true
UNION ALL
SELECT cl.task_id, cl.created_at, cl.identifier, cl.claims, cl.failures,
       cl.content_type, cl.payload, cl.headers, cl.system_meta, cl.parent_id, cl.root_id,
       NULL::int, NULL::smallint, NULL::boolean, NULL::timestamptz,
       NULL::boolean
FROM claimed cl
