SELECT q.task_id, q.identifier, q.claims, q.failures, n.name, q.created_at,
       q.progress, q.progress_message, q.progress_at, q.cancel_requested_at
FROM varde.run_queue q
LEFT JOIN varde.node n ON n.id = q.node_id
WHERE q.topic_id = ? AND q.state = 1
ORDER BY q.task_id ASC
LIMIT ?
