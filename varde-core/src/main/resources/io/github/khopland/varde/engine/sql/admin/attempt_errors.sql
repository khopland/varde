SELECT e.attempt, e.failed_at, n.name, e.kind, e.error
FROM varde.task_attempt_error e
LEFT JOIN varde.node n ON n.id = e.node_id
WHERE e.task_id = ?
ORDER BY e.attempt DESC
