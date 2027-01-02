-- Never waits for a lock: an open transaction that has locked one task would hold up all others. Nor does it for the row of a
-- batch, which a push to that batch locks, and which counts the tasks that finish here: cancelled ones and crash loops
  AND (r.batch_id IS NULL OR (r.cancel_requested_at IS NULL AND r.lease_requeues < 5)
       OR EXISTS (SELECT 1 FROM varde.task_batch b WHERE b.batch_id = r.batch_id FOR UPDATE SKIP LOCKED))
FOR UPDATE SKIP LOCKED
