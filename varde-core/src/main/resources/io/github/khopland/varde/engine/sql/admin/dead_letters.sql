SELECT task_id, identifier, claims, failures, created_at, dead_at,
       content_type, payload, headers, last_error
FROM varde.dead_letter
WHERE topic_id = ?
ORDER BY dead_at DESC
LIMIT ?
