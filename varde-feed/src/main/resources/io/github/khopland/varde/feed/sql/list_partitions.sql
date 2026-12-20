SELECT p.feed_name, p.partition_name, p.cursor_value, p.version, p.paused,
       COALESCE(f.paused, false) AS feed_paused,
       COALESCE(f.skip_failing, 0) AS skip_failing,
       p.items_ingested, p.items_rejected, p.failures, p.failing_since, p.last_error,
       p.last_polled_at, p.last_moved_at,
       p.paused_at, p.paused_reason, p.paused_by,
       p.completed, p.completed_at, p.initial_scan_done, p.forward_cursor_value,
       p.lower_cursor_value, p.upper_cursor_value
FROM varde.feed_partition p
LEFT JOIN varde.feed f ON f.feed_name = p.feed_name
WHERE p.feed_name = ? AND p.replay_id = ''
ORDER BY p.partition_name ASC
