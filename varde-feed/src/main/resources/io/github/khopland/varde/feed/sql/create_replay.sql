INSERT INTO varde.feed_partition
    (replay_id, feed_name, partition_name, lower_cursor_value, upper_cursor_value,
     cursor_value, version, replay_status, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, 0, 0, ?, now())
