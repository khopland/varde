-- How the tasks of a wave are doing: those that failed, also if they are tried again, and those that have not been through yet.
-- One that is in neither table has succeeded and was not kept.
SELECT (SELECT count(*) FROM varde.task_outcome o WHERE o.task_id = ANY (?) AND o.outcome = 6)
           + count(*) FILTER (WHERE q.failures > 0) AS failed,
       count(*) FILTER (WHERE q.failures = 0 AND q.stage <> 3) AS waiting
FROM varde.run_queue q
WHERE q.task_id = ANY (?)
