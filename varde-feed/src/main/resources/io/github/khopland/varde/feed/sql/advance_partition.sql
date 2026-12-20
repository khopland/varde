UPDATE varde.feed_partition
SET cursor_value = ?,
    lower_cursor_value = ?,
    upper_cursor_value = ?,
    version = version + 1,
    items_ingested = items_ingested + ?,
    items_rejected = items_rejected + ?,
    failures = CASE WHEN ? THEN 0 ELSE failures END,
    failing_since = CASE WHEN ? THEN NULL ELSE failing_since END,
    last_error = CASE WHEN ? THEN NULL ELSE last_error END,
    completed = CASE WHEN ? THEN true ELSE completed END,
    completed_at = CASE WHEN ? THEN ? ELSE completed_at END,
    initial_scan_done = CASE WHEN ? THEN true ELSE initial_scan_done END,
    last_polled_at = ?,
    last_moved_at = CASE WHEN ? > 0 THEN ? ELSE last_moved_at END,
    updated_at = ?
WHERE feed_name = ? AND partition_name = ? AND replay_id = '' AND version = ? AND NOT paused AND NOT completed
  AND NOT EXISTS (SELECT 1 FROM varde.feed f WHERE f.feed_name = ? AND f.paused)
