-- Tasks that succeeded and leave nothing behind
DELETE FROM varde.run_queue q
USING unnest(:ids::bigint[], :claims::int[]) AS c(task_id, claims)
WHERE q.task_id = c.task_id AND q.claims = c.claims AND q.node_id IS NOT NULL
RETURNING q.task_id
