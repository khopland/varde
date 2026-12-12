SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error
FROM varde.task_outcome
WHERE topic_id = ?
  AND completed_at >= ? AND completed_at < ?
  AND (?::smallint IS NULL OR outcome = ?::smallint)
  AND (?::timestamptz IS NULL OR (completed_at, task_id) < (?::timestamptz, ?::bigint))
ORDER BY completed_at DESC, task_id DESC
LIMIT ?
