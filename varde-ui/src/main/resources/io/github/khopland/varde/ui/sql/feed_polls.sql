-- The partitions that may be polled now
SELECT p.partition_name
FROM varde.feed p
JOIN varde.feed f ON f.feed_name = p.feed_name AND f.partition_name = ''
WHERE p.feed_name = :feed::text AND p.partition_name <> '' AND :partition::text IN ('', p.partition_name)
  AND p.replay_of IS NULL AND p.completed_at IS NULL AND p.paused_at IS NULL AND f.paused_at IS NULL
  AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.name = :topic::text)
