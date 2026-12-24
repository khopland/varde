-- Whether an action was on this task, pushed it as a copy, or was on its batch
(a.task_ids @> ARRAY[:task::bigint] OR a.copy_ids @> ARRAY[:task::bigint]
    OR a.batch_id = (SELECT q.batch_id FROM varde.run_queue q WHERE q.task_id = :task::bigint
                     UNION ALL
                     SELECT o.batch_id FROM varde.task_outcome o WHERE o.task_id = :task::bigint AND o.outcome <> 0))
