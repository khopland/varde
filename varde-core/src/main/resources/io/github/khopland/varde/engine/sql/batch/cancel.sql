UPDATE varde.task_batch b SET state = 3, completed_at = :now WHERE b.batch_id = :batch::bigint AND b.state IN (0, 1)
