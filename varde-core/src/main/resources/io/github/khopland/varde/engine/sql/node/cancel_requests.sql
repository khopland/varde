-- Which of the tasks that run here have a cancel request
SELECT q.task_id
FROM varde.run_queue q
WHERE q.task_id = ANY (:ids::bigint[]) AND q.node_id = :node::bigint AND q.cancel_requested_at IS NOT NULL
