SELECT b.batch_id, b.name, b.batch_key, b.state, b.total_count, b.pending_count, b.succeeded_count, b.dead_letter_count,
       b.cancelled_count, b.filtered_count, b.expired_count, t.name AS on_complete_topic, b.on_complete_identifier,
       b.created_at, b.sealed_at, b.completed_at
FROM varde.task_batch b
LEFT JOIN varde.topic t ON t.id = b.on_complete_topic_id
WHERE (:batch::bigint IS NULL OR b.batch_id = :batch::bigint)
  AND (NOT :running::boolean OR b.state IN (0, 1))
  AND (:before::bigint IS NULL OR b.batch_id < :before::bigint)
ORDER BY b.batch_id DESC
LIMIT :limit::int
