SELECT id, feed_name, partition_name, action, detail, occurred_at
FROM varde.feed_history
WHERE feed_name = ?
ORDER BY occurred_at DESC, id DESC
LIMIT ?
