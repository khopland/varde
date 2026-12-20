INSERT INTO varde.feed_partition
    (feed_name, partition_name, cursor_value, forward_cursor_value,
     lower_cursor_value, upper_cursor_value,
     completed, completed_at, initial_scan_done, version, paused, updated_at)
VALUES (?, ?, ?, ?, ?, ?, false, NULL, ?, 1, false, ?)
ON CONFLICT (feed_name, partition_name, replay_id) DO UPDATE
SET cursor_value = EXCLUDED.cursor_value,
    forward_cursor_value = EXCLUDED.forward_cursor_value,
    lower_cursor_value = EXCLUDED.lower_cursor_value,
    upper_cursor_value = EXCLUDED.upper_cursor_value,
    completed = false,
    completed_at = NULL,
    initial_scan_done = EXCLUDED.initial_scan_done,
    version = varde.feed_partition.version + 1,
    updated_at = EXCLUDED.updated_at
