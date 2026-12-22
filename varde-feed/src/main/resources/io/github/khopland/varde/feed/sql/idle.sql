UPDATE varde.feed p
SET last_polled_at = :now, failures = 0, failing_since = NULL, last_error = NULL
WHERE p.id = :id::bigint AND p.version = :version::bigint AND p.paused_at IS NULL
