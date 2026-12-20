INSERT INTO varde.feed_partition
    (feed_name, partition_name, version, paused, items_ingested, last_moved_at, updated_at)
VALUES (?, ?, 0, false, ?, ?, ?)
ON CONFLICT (feed_name, partition_name, replay_id) DO UPDATE
SET items_ingested = varde.feed_partition.items_ingested + EXCLUDED.items_ingested,
    last_moved_at = CASE WHEN EXCLUDED.items_ingested > 0 THEN EXCLUDED.last_moved_at ELSE varde.feed_partition.last_moved_at END,
    updated_at = EXCLUDED.updated_at
