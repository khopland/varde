UPDATE varde.feed_replay
SET status = 2, version = version + 1, finished_at = ?
WHERE id = ? AND feed_name = ? AND status = 0
