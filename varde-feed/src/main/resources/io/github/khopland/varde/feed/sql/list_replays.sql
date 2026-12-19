SELECT id, feed_name, partition_name, from_cursor, to_cursor, current_cursor,
       version, status, items_replayed, created_at, finished_at
FROM varde.feed_replay
WHERE feed_name = ?
ORDER BY created_at DESC
