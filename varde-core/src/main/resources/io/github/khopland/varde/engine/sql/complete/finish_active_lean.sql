WITH uniq AS (
    SELECT DISTINCT u.id, u.claims
    FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
),
locked AS MATERIALIZED (
    SELECT q.ctid AS tid, q.topic_id, q.batch_id
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
lean_check AS (
    SELECT NOT EXISTS (
        SELECT 1
        FROM locked l
        LEFT JOIN varde.topic t ON t.id = l.topic_id
        WHERE l.batch_id IS NOT NULL
           OR COALESCE(t.succeeded_retention_days > 0, true)
    ) AS lean_ok
),
del AS (
    DELETE FROM varde.run_queue q
    WHERE (SELECT lc.lean_ok FROM lean_check lc)
      AND q.ctid = ANY (ARRAY(SELECT l.tid FROM locked l))
    RETURNING q.task_id
)
SELECT (SELECT lc.lean_ok FROM lean_check lc) AS lean_ok,
       (SELECT count(*)::int FROM del) AS done_count
