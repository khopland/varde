WITH p AS (
    SELECT ?::text AS bucket_key, ?::float8 AS capacity, ?::float8 AS per_second,
           now() + ?::bigint * interval '1 microsecond' AS now
)
SELECT LEAST(p.capacity, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM p.now - b.refilled_at)) * p.per_second)
FROM p
JOIN varde.rate_limit_bucket b ON b.bucket_key = p.bucket_key
