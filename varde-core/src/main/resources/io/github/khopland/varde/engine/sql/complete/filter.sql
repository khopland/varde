WITH uniq AS (
    SELECT DISTINCT ON (u.id) u.id, u.claims, u.reason
    FROM unnest(?::bigint[], ?::int4[], ?::text[]) AS u(id, claims, reason)
    ORDER BY u.id
),
locked AS MATERIALIZED (
    SELECT q.task_id, u.reason
    FROM uniq u
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
),
del AS (
    DELETE FROM varde.run_queue q
    USING locked l
    WHERE q.task_id = l.task_id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, l.reason,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
),
ins_outcomes AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT d.task_id, d.created_at, (now() + (?::bigint * interval '1 microsecond')),
           d.topic_id, d.identifier, 5, d.claims, d.failures, d.reason,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
    FROM del d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.filtered_retention_days > 0
)
SELECT ARRAY(SELECT d.task_id FROM del d) AS done_ids
