-- Removes messages that a run has recorded without a worker having claimed them
DELETE FROM varde.run_queue WHERE task_id = ANY(:tasks::bigint[]) AND stage = 0
