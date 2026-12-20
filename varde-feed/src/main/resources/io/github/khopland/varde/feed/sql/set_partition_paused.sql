INSERT INTO varde.feed_partition
    (feed_name, partition_name, paused, paused_at, paused_reason, paused_by, version, updated_at)
VALUES (?, ?, ?, ?, ?, ?, 1, ?)
ON CONFLICT (feed_name, partition_name, replay_id) DO UPDATE
SET paused = EXCLUDED.paused,
    paused_at = EXCLUDED.paused_at,
    paused_reason = EXCLUDED.paused_reason,
    paused_by = EXCLUDED.paused_by,
    version = varde.feed_partition.version + 1,
    updated_at = EXCLUDED.updated_at
