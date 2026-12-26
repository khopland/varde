-- Saves how far a running task has come. One that gets further is in no crash loop, so it may lose its node again.
UPDATE varde.run_queue q
SET system_meta    = COALESCE(q.system_meta, '{}') || jsonb_build_object('cursor', :cursor::text),
    lease_requeues = CASE WHEN q.system_meta ->> 'cursor' IS DISTINCT FROM :cursor::text THEN 0 ELSE q.lease_requeues END
WHERE q.task_id = :task::bigint AND q.node_id = :node::bigint AND q.claims = :claims::int AND q.created_at = :created::timestamptz
RETURNING q.task_id
