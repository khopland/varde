-- Merges what a step of a running task gave into system_meta->'once'. Merging in Postgres keeps concurrent
-- transactions on the same task from persisting another rolled-back transaction's step. One that gets further is in no
-- crash loop, so it may lose its node again.
UPDATE varde.run_queue q
SET system_meta = COALESCE(q.system_meta, '{}')
    || jsonb_build_object('once', (COALESCE((q.system_meta ->> 'once')::jsonb, '{}'::jsonb) || :once::jsonb)::text),
    lease_requeues = 0
WHERE q.task_id = :task::bigint AND q.node_id = :node::bigint AND q.claims = :claims::int AND q.created_at = :created::timestamptz
RETURNING q.task_id
