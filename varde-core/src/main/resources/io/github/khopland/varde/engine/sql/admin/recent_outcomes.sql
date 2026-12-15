SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error
FROM varde.task_outcome
WHERE topic_id = ?
ORDER BY completed_at DESC, task_id DESC
LIMIT ?
