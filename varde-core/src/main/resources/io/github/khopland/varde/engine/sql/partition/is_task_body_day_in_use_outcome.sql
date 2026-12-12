SELECT EXISTS(
    SELECT 1 FROM varde.task_outcome o
    WHERE o.completed_at >= ?
      AND o.created_at >= ?
      AND o.created_at < ?
)
