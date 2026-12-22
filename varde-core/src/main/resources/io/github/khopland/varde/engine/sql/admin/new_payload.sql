UPDATE varde.run_queue q
SET content_type = :content_type::text, payload = :payload::bytea
WHERE q.task_id = :task::bigint
