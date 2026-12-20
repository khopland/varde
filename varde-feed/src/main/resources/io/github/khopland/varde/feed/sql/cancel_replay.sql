UPDATE varde.feed_partition
SET replay_status = 2, version = version + 1, completed_at = ?
WHERE replay_id = ? AND replay_id <> '' AND feed_name = ? AND replay_status = 0
