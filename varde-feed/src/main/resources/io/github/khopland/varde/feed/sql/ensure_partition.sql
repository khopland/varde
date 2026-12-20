INSERT INTO varde.feed_partition
    (feed_name, partition_name, cursor_value, forward_cursor_value,
     lower_cursor_value, upper_cursor_value, version, paused, updated_at)
VALUES (?, ?, ?, ?, ?, ?, 0, false, ?)
ON CONFLICT (feed_name, partition_name, replay_id) DO NOTHING
