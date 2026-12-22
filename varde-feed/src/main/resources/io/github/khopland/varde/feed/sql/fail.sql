-- Leaves the version alone, so that it does not fence a poll
UPDATE varde.feed p
SET failures = p.failures + 1, failing_since = COALESCE(p.failing_since, :now), last_error = :error::text,
    last_polled_at = :now
WHERE p.id = :id::bigint
RETURNING p.failures
