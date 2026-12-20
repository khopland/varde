SELECT q.task_id
FROM varde.run_queue q
WHERE q.batch_id = ?
  AND NOT (q.state = 1 AND q.cancel_requested_at IS NOT NULL)
ORDER BY q.task_id
LIMIT ?
FOR UPDATE
