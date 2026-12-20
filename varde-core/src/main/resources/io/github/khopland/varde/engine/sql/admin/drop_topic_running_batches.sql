SELECT EXISTS (
    SELECT 1
    FROM varde.task_batch b
    WHERE b.state IN (0, 1)
      AND b.on_complete_topic_id = ?
)
