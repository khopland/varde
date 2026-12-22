-- Running tasks are told at their node's next heartbeat; the caller finishes the waiting ones in the same transaction
UPDATE varde.run_queue q
SET cancel_requested_at = COALESCE(q.cancel_requested_at, :now)
WHERE q.task_id = ANY (ARRAY({{target}} FOR UPDATE OF q {{wait}}))
{{returning}}
