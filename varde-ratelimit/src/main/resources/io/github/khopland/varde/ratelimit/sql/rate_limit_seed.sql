-- A bucket starts full
WITH p AS (
    SELECT ?::text AS bucket_key, ?::float8 AS capacity, ?::float8 AS per_second,
           now() + ?::bigint * interval '1 microsecond' AS now
)
INSERT INTO varde.rate_limit_bucket (bucket_key, tokens, refilled_at)
SELECT p.bucket_key, p.capacity, p.now FROM p
ON CONFLICT (bucket_key) DO NOTHING
