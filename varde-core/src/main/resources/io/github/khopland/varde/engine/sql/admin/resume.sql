-- For change.sql. The newest task per identifier goes on absorbing COALESCE pushes, unless one pushed since does
stage = 0, run_at = :now, suspend_reason = NULL, lane_slot = NULL,
    coalescable = q.coalescable AND :coalesces::boolean AND NOT EXISTS (
        SELECT 1 FROM varde.run_queue w
        WHERE w.topic_id = q.topic_id AND w.identifier = q.identifier AND w.coalescable
          AND (w.stage <> 3 OR (w.task_id > q.task_id AND w.task_id IN (SELECT x.task_id FROM target x))))
