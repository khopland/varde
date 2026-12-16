WITH doomed AS (
    SELECT o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = ?
      AND o.outcome = ?
      AND o.completed_at < ?
    ORDER BY o.completed_at ASC
    LIMIT ?
)
DELETE FROM varde.task_outcome o
USING doomed d
WHERE o.task_id = d.task_id
