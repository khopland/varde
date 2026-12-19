INSERT INTO varde.feed (feed_name, paused, paused_at, paused_reason, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (feed_name) DO NOTHING
