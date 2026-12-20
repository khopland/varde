WITH cancel_in AS (
    SELECT u.id, u.err
    FROM unnest(?::bigint[], ?::text[]) AS u(id, err)
),
del_cancel AS (
    DELETE FROM varde.run_queue q
    USING cancel_in c
    WHERE q.task_id = c.id
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, c.err,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id, q.batch_id
)
INSERT INTO varde.task_outcome (
    task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error,
    content_type, payload, headers, system_meta, parent_id, root_id, batch_id
)
SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures, d.err,
       d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
FROM del_cancel d
JOIN varde.topic t ON t.id = d.topic_id
WHERE t.cancelled_retention_days > 0
