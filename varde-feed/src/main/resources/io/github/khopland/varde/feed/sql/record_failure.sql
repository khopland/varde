UPDATE varde.feed_partition
SET failures = failures + 1,
    failing_since = COALESCE(failing_since, ?),
    last_error = ?,
    last_polled_at = ?,
    updated_at = ?
WHERE feed_name = ? AND partition_name = ? AND replay_id = ''
RETURNING failures
