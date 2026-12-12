SELECT id, topic, identifier, state, claims, failures,
       parent_id, root_id, created_at, completed_at, last_error, progress, progress_message
FROM varde.task_view
WHERE identifier = ?
ORDER BY id DESC
LIMIT ?
