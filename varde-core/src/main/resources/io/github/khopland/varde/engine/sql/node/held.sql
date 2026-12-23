-- Tasks this node holds in the database that it does not know of: a claim whose answer got lost
SELECT q.task_id, q.claims, q.created_at
FROM varde.run_queue q
WHERE q.node_id = :node::bigint AND q.task_id <> ALL (:ids::bigint[])
