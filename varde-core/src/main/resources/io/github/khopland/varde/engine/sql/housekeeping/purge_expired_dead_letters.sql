WITH doomed AS (
    SELECT d.task_id
    FROM varde.dead_letter d
    WHERE d.topic_id = ?
      AND d.dead_at < ?
    ORDER BY d.dead_at
    LIMIT ?
)
DELETE FROM varde.dead_letter d
USING doomed x
WHERE d.task_id = x.task_id
RETURNING d.task_id
