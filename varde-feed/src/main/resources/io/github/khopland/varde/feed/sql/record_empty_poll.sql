UPDATE varde.feed_partition
SET last_polled_at = ?, updated_at = ?,
    failures = 0, failing_since = NULL, last_error = NULL
WHERE feed_name = ? AND partition_name = ? AND replay_id = '' AND version = ? AND NOT paused
