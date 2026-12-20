SELECT b.batch_id, b.name, b.state, b.total_count, b.pending_count, b.succeeded_count, b.dead_letter_count,
       b.cancelled_count, b.filtered_count, b.expired_count, t.name AS on_complete_topic, b.on_complete_identifier,
       b.created_at, b.sealed_at, b.completed_at
FROM varde.task_batch b
LEFT JOIN varde.topic t ON t.id = b.on_complete_topic_id
WHERE (?::boolean IS NOT TRUE OR b.state IN (0, 1))
  AND (?::bigint IS NULL OR b.batch_id < ?::bigint)
ORDER BY b.batch_id DESC
LIMIT ?
