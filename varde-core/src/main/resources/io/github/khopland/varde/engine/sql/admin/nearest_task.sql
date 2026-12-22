SELECT x.task_id
FROM (
    (SELECT q.task_id FROM varde.run_queue q WHERE q.created_at {{side}} :at::timestamptz ORDER BY q.task_id {{order}} LIMIT 1)
    UNION ALL
    (SELECT o.task_id FROM varde.task_outcome o WHERE o.created_at {{side}} :at::timestamptz ORDER BY o.task_id {{order}} LIMIT 1)
) x
ORDER BY x.task_id {{order}}
LIMIT 1
