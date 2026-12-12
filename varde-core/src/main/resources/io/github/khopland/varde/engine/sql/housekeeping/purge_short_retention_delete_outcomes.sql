WITH doomed AS (
    SELECT o.completed_at, o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = ?
      AND o.outcome = ?
      AND o.completed_at < ?
    ORDER BY o.completed_at
    LIMIT ?
)
DELETE FROM varde.task_outcome o
USING doomed d
WHERE o.completed_at = d.completed_at AND o.task_id = d.task_id
RETURNING o.task_id, o.created_at
