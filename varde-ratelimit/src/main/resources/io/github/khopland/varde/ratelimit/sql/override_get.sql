SELECT topic_name, permits, per_ms, burst, updated_at, updated_by, revision
FROM varde.rate_limit_override
WHERE topic_name = ?
