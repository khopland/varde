SELECT %s(task_id) FROM (
    (SELECT task_id FROM varde.run_queue WHERE created_at %s ? ORDER BY task_id %s LIMIT 1)
    UNION ALL
    (SELECT task_id FROM varde.dead_letter WHERE created_at %s ? ORDER BY task_id %s LIMIT 1)
    UNION ALL
    (SELECT task_id FROM varde.task_outcome WHERE created_at %s ? ORDER BY task_id %s LIMIT 1)
) t
