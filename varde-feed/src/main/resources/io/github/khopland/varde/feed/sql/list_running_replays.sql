SELECT replay_id AS id, feed_name, partition_name,
       lower_cursor_value AS from_cursor, upper_cursor_value AS to_cursor,
       cursor_value AS current_cursor, version, replay_status AS status,
       items_ingested AS items_replayed, created_at, completed_at AS finished_at
FROM varde.feed_partition
WHERE feed_name = ? AND replay_id <> '' AND replay_status = 0
ORDER BY created_at DESC
