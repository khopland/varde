UPDATE varde.feed_replay r
SET current_cursor = ?,
    version = version + 1,
    items_replayed = items_replayed + ?,
    status = CASE WHEN ? THEN 1 ELSE 0 END,
    finished_at = CASE WHEN ? THEN ? ELSE finished_at END
WHERE id = ? AND version = ? AND status = 0
  AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = r.feed_name AND f.paused)
  AND NOT EXISTS (SELECT 1 FROM varde.feed_partition p
                  WHERE p.feed_name = r.feed_name AND p.partition_name = r.partition_name AND p.paused)
