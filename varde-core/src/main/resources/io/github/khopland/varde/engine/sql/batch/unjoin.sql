-- Undoes a batch/join update in the same transaction when the subsequent push inserted nothing because the topic was deleted.
UPDATE varde.task_batch b
SET total_count = b.total_count - :tasks::int, pending_count = b.pending_count - :tasks::int
WHERE b.batch_id = :batch::bigint
