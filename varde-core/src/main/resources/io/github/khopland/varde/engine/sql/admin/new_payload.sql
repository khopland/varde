UPDATE varde.run_queue q
SET content_type = :content_type::text, payload = :payload::bytea,
    system_meta = q.system_meta - ARRAY['first_run', 'cursor', 'once', 'signals'] -- another payload is other work, with its own idempotency key, nothing done yet and no answers
WHERE q.task_id = :task::bigint
