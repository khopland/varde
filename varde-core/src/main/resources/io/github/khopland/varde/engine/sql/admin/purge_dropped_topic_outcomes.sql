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
    RETURNING 1
)
SELECT count(*)::int FROM outcomes
