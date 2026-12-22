UPDATE varde.task_batch b SET state = 1, sealed_at = :now WHERE b.batch_id = :batch::bigint AND b.state = 0
