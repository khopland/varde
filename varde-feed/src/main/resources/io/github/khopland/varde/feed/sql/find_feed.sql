SELECT feed_name, paused, paused_at, paused_reason, paused_by
FROM varde.feed
WHERE feed_name = ?
