UPDATE varde.task_batch b
SET on_complete_topic_id = o.merged_into
FROM varde.topic o
WHERE o.id = :topic::int AND b.on_complete_topic_id = o.id AND b.state IN (0, 1)
