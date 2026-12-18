SELECT task_id, identifier, outcome, claims, failures, created_at, completed_at, last_error,
       system_meta->>'discard_reason', system_meta->>'discarded_by'
FROM varde.task_outcome
WHERE topic_id = ?
  AND completed_at >= ? AND completed_at < ?%s
ORDER BY completed_at DESC, task_id DESC
LIMIT ?
