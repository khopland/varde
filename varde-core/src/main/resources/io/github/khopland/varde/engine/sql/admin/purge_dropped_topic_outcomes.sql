WITH doomed AS (
    SELECT o.completed_at, o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = ?
    LIMIT ?
),
outcomes AS (
    DELETE FROM varde.task_outcome o
    USING doomed d
    WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
    RETURNING o.task_id, o.created_at
),
bodies AS (
    DELETE FROM varde.task_body b
    USING outcomes x
    WHERE b.created_at = x.created_at AND b.id = x.task_id
)
SELECT count(*)::int FROM outcomes
