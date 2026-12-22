-- Ends one partition or replay, or all partitions of the feed
UPDATE varde.feed p
SET completed_at = :now, version = p.version + 1, cancelled = p.replay_of IS NOT NULL
WHERE p.feed_name = :feed::text AND p.completed_at IS NULL
  AND CASE WHEN :partition::text = '' THEN p.partition_name <> '' AND p.replay_of IS NULL
           ELSE p.partition_name = :partition::text END
