UPDATE varde.task_batch b
SET state        = 3,
    completed_at = now() + (?::bigint * interval '1 microsecond')
WHERE b.batch_id = ?
  AND b.state IN (0, 1)
RETURNING b.batch_id
