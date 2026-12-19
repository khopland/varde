INSERT INTO varde.feed (feed_name, skip_failing, updated_at)
VALUES (?, ?, ?)
ON CONFLICT (feed_name) DO UPDATE
SET skip_failing = varde.feed.skip_failing + EXCLUDED.skip_failing,
    updated_at = EXCLUDED.updated_at
