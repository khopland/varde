WITH params AS NOT MATERIALIZED (
    SELECT
        ?::text             AS bucket_key,
        ?::double precision AS capacity,
        ?::double precision AS rate_per_sec,
        ?::integer          AS unused,
        now() + (?::bigint * interval '1 microsecond') AS cur_ts
)
UPDATE varde.rate_limit_bucket b
SET
    tokens = LEAST(
        p.capacity,
        LEAST(
            p.capacity,
            b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
        ) + p.unused
    ),
    refilled_at = GREATEST(b.refilled_at, p.cur_ts)
FROM params p
WHERE b.bucket_key = p.bucket_key
