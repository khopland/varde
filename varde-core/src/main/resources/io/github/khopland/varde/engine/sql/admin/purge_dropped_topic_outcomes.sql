WITH doomed AS (
    SELECT o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = ?
    LIMIT ?
),
outcomes AS (
    DELETE FROM varde.task_outcome o
    USING doomed d
    WHERE o.task_id = d.task_id
    RETURNING 1
)
SELECT count(*)::int FROM outcomes
