WITH doomed AS (
    SELECT o.task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = ?
      AND o.outcome = ?
      AND o.completed_at < ?
    ORDER BY o.completed_at ASC
    LIMIT ?
)
-- An array, not a join: joined, a generic plan may read the whole table to find the doomed rows again
DELETE FROM varde.task_outcome o
WHERE o.task_id = ANY (ARRAY(SELECT d.task_id FROM doomed d))
RETURNING o.task_id
