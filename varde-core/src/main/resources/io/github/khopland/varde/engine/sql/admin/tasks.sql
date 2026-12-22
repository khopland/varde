SELECT v.*
FROM varde.task_view v
WHERE {{where}}
ORDER BY v.id {{order}}
LIMIT :limit::bigint
