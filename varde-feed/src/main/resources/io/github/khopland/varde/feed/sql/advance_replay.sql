UPDATE varde.feed_partition r
SET cursor_value = ?,
    version = version + 1,
    items_ingested = items_ingested + ?,
    replay_status = CASE WHEN ? THEN 1 ELSE 0 END,
    completed_at = CASE WHEN ? THEN ? ELSE completed_at END
WHERE r.replay_id = ? AND r.replay_id <> '' AND r.version = ? AND r.replay_status = 0
  AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = r.feed_name AND f.paused)
  AND NOT EXISTS (SELECT 1 FROM varde.feed_partition p
                  WHERE p.feed_name = r.feed_name AND p.partition_name = r.partition_name
                    AND p.replay_id = '' AND p.paused)
