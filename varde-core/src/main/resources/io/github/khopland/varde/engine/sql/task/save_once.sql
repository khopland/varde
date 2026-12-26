-- Saves what the steps of a running task gave. One that gets further is in no crash loop, so it may lose its node again.
UPDATE varde.run_queue q
SET system_meta = COALESCE(q.system_meta, '{}') || jsonb_build_object('once', :once::text), lease_requeues = 0
WHERE q.task_id = :task::bigint AND q.node_id = :node::bigint AND q.claims = :claims::int AND q.created_at = :created::timestamptz
RETURNING q.task_id
