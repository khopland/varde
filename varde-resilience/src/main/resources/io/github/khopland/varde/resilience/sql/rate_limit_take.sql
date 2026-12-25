-- Takes up to max_tasks whole tokens, and returns how many it got and what is left. No row: there is no such bucket yet.
-- The lock makes this read the bucket as the takes before it left it. It does not wait for the disk: after a crash of
-- Postgres a few tokens may be spent twice, which is better than a flush for each claim.
WITH p AS (
    SELECT ?::text AS bucket_key, ?::float8 AS capacity, ?::float8 AS per_second,
           now() + ?::bigint * interval '1 microsecond' AS now,
           ?::int AS max_tasks, set_config('synchronous_commit', 'off', true) AS async
), bucket AS (
    SELECT b.bucket_key, p.max_tasks, p.now,
           LEAST(p.capacity, b.tokens + GREATEST(0, EXTRACT(EPOCH FROM p.now - b.refilled_at)) * p.per_second) AS tokens
    FROM p
    JOIN varde.rate_limit_bucket b ON b.bucket_key = p.bucket_key
    WHERE p.async = 'off'
    FOR UPDATE OF b
), taken AS (
    UPDATE varde.rate_limit_bucket b
    SET tokens = k.tokens - LEAST(k.max_tasks, floor(k.tokens)),
        refilled_at = GREATEST(b.refilled_at, k.now)
    FROM bucket k
    WHERE b.bucket_key = k.bucket_key AND k.tokens >= 1
)
SELECT LEAST(k.max_tasks, floor(k.tokens))::int AS granted, k.tokens - LEAST(k.max_tasks, floor(k.tokens)) AS tokens_left
FROM bucket k
