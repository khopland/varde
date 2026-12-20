INSERT INTO varde.feed_partition
    (feed_name, partition_name, version, paused, completed, completed_at, updated_at)
VALUES (?, ?, 1, false, true, ?, ?)
ON CONFLICT (feed_name, partition_name, replay_id) DO UPDATE
SET completed = true,
    completed_at = COALESCE(varde.feed_partition.completed_at, EXCLUDED.completed_at),
    version = varde.feed_partition.version + 1,
    updated_at = EXCLUDED.updated_at
