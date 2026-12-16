WITH uniq AS (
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
del AS (
    DELETE FROM varde.run_queue q
    WHERE q.ctid = ANY (ARRAY(SELECT l.tid FROM locked l))
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
%s,
ins_outcomes AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
           d.topic_id, d.identifier, ?, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id
    FROM del d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE (CASE ?::smallint
               WHEN 1 THEN t.succeeded_retention_days
               WHEN 2 THEN t.cancelled_retention_days
               ELSE 1
           END) > 0
)
SELECT count(*)::int FROM del
