-- Sealed batches with nothing pending that were not completed yet: a node stopped between finishing the last
-- member and completing the batch. Completed by the maintenance sweep.
SELECT b.batch_id
FROM varde.task_batch b
WHERE b.state = 1
  AND b.pending_count = 0
ORDER BY b.batch_id
LIMIT ?
