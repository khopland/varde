UPDATE varde.feed_partition
SET completed = true, completed_at = COALESCE(completed_at, ?),
    version = version + 1, updated_at = ?
WHERE feed_name = ? AND replay_id = ''
