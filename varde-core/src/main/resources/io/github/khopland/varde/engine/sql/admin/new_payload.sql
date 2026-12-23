UPDATE varde.run_queue q
SET content_type = :content_type::text, payload = :payload::bytea,
    system_meta = q.system_meta - 'first_run' -- another payload is not the same work, so it gets an idempotency key of its own
WHERE q.task_id = :task::bigint
