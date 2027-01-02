-- The claims that a takeover left because someone has locked the task, or the batch that would count it
UNION ALL
SELECT p.task_id, NULL, NULL, NULL, NULL, NULL, p.node_id, p.claims, p.created_at
FROM picked p
WHERE NOT EXISTS (SELECT 1 FROM done d WHERE d.task_id = p.task_id)
