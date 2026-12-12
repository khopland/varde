SELECT task_id, identifier, claims, failures, created_at, dead_at,
       content_type, payload, headers, last_error
FROM varde.dead_letter
WHERE topic_id = ? AND task_id > ?
ORDER BY task_id ASC
LIMIT ?
