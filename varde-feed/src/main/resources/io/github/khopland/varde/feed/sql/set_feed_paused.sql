INSERT INTO varde.feed (feed_name, paused, paused_at, paused_reason, paused_by, updated_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (feed_name) DO UPDATE
SET paused = EXCLUDED.paused,
    paused_at = EXCLUDED.paused_at,
    paused_reason = EXCLUDED.paused_reason,
    paused_by = EXCLUDED.paused_by,
    updated_at = EXCLUDED.updated_at
