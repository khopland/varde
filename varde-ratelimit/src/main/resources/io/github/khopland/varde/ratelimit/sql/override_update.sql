UPDATE varde.rate_limit_override
SET permits    = ?,
    per_ms     = ?,
    burst      = ?,
    updated_at = now(),
    updated_by = ?,
    revision   = revision + 1
WHERE topic_name = ? AND revision = ?
RETURNING topic_name, permits, per_ms, burst, updated_at, updated_by, revision
