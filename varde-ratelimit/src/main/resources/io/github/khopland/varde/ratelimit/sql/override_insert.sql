INSERT INTO varde.rate_limit_override (topic_name, permits, per_ms, burst, updated_at, updated_by, revision)
VALUES (?, ?, ?, ?, now(), ?, 1)
ON CONFLICT (topic_name) DO NOTHING
RETURNING topic_name, permits, per_ms, burst, updated_at, updated_by, revision
