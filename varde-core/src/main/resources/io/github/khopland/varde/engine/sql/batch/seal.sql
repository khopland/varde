UPDATE varde.task_batch b
SET state     = 1,
    sealed_at = now() + (?::bigint * interval '1 microsecond')
WHERE b.batch_id = ?
  AND b.state = 0
RETURNING b.pending_count
