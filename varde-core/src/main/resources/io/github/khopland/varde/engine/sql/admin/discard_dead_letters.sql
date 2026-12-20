WITH target AS (%s),
audit AS (
    SELECT ?::jsonb AS meta
),
del AS (
    DELETE FROM varde.dead_letter d
    WHERE d.task_id IN (SELECT task_id FROM target)
    RETURNING d.task_id, d.created_at, d.topic_id, d.identifier, d.claims, d.failures, d.last_error,
              d.content_type, d.payload, d.headers, d.system_meta, d.parent_id, d.root_id, d.batch_id
),
ins AS (
    INSERT INTO varde.task_outcome (
        task_id, created_at, completed_at, topic_id, identifier, outcome, claims, failures, last_error,
        content_type, payload, headers, system_meta, parent_id, root_id, batch_id
    )
    SELECT del.task_id, del.created_at, ?, del.topic_id, del.identifier, 4,
           del.claims, del.failures, del.last_error,
           del.content_type, del.payload, del.headers,
           CASE WHEN audit.meta IS NULL THEN del.system_meta
                ELSE COALESCE(del.system_meta, '{}'::jsonb) || audit.meta
           END,
           del.parent_id, del.root_id, del.batch_id
    FROM del
    CROSS JOIN audit
    JOIN varde.topic t ON t.id = del.topic_id
    WHERE t.discarded_retention_days > 0
)
SELECT del.topic_id, count(*)::int FROM del GROUP BY del.topic_id
