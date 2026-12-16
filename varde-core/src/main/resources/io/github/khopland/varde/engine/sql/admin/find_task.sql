SELECT id, topic, identifier, state, claims, failures,
       parent_id, root_id, created_at, completed_at, last_error
FROM varde.task_view
WHERE id = ?
LIMIT 1
