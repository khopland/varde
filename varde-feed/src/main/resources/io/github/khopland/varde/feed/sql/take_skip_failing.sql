UPDATE varde.feed
SET skip_failing = skip_failing - 1, updated_at = ?
WHERE feed_name = ? AND skip_failing > 0
