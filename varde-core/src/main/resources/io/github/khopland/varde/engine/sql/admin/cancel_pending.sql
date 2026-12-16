WITH del AS (
    DELETE FROM varde.run_queue q
    WHERE q.topic_id = ? AND q.identifier = ? AND q.claims = 0 AND q.state IN (0, 2)
    RETURNING q.task_id, q.created_at, q.topic_id, q.identifier, q.claims, q.failures, q.batch_id,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
),
ins AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures,
        content_type, payload, headers, system_meta, parent_id, root_id
    )
    SELECT d.task_id, d.created_at, ?, d.topic_id, d.identifier, 2, d.claims, d.failures,
           d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id
    FROM del d
    JOIN varde.topic t ON t.id = d.topic_id
    WHERE t.cancelled_retention_days > 0
),
%s
SELECT count(*)::int FROM del
