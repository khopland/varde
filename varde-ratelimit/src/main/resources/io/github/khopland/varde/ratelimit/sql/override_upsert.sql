INSERT INTO varde.rate_limit_override (topic_name, permits, per_ms, burst, updated_at, updated_by, revision)
VALUES (?, ?, ?, ?, now(), ?, 1)
ON CONFLICT (topic_name) DO UPDATE
SET permits    = EXCLUDED.permits,
    per_ms     = EXCLUDED.per_ms,
    burst      = EXCLUDED.burst,
    updated_at = now(),
    updated_by = EXCLUDED.updated_by,
    revision   = varde.rate_limit_override.revision + 1
RETURNING topic_name, permits, per_ms, burst, updated_at, updated_by, revision
