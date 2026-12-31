-- Fills the bucket up to now, and puts tokens back. Does not wait for the disk, see rate_limit_take.sql.
WITH p AS (
    SELECT ?::text AS bucket_key, ?::float8 AS capacity, ?::float8 AS per_second,
           now() + ?::bigint * interval '1 microsecond' AS now,
           ?::int AS unused, set_config('synchronous_commit', 'off', true) AS async
)
UPDATE varde.rate_limit_bucket b
SET tokens = LEAST(p.capacity,
        LEAST(p.capacity, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM p.now - b.refilled_at)) * p.per_second) + p.unused),
    refilled_at = GREATEST(b.refilled_at, p.now)
FROM p
WHERE b.bucket_key = p.bucket_key AND p.async = 'off'
RETURNING b.tokens
