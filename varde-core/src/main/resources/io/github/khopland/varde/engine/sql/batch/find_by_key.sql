SELECT b.batch_id, b.name, b.batch_key, b.state, b.total_count, b.pending_count, b.succeeded_count, b.dead_letter_count,
       b.cancelled_count, b.filtered_count, b.expired_count, t.name AS on_complete_topic, b.on_complete_identifier,
       b.created_at, b.sealed_at, b.completed_at
FROM varde.task_batch b
LEFT JOIN varde.topic t ON t.id = b.on_complete_topic_id
WHERE b.batch_key IS NOT NULL
  AND b.batch_key = :key::text
  AND b.state IN (0, 1)
