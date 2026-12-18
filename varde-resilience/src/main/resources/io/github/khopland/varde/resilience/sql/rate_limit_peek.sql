SELECT
    LEAST(
        ?::double precision,
        b.tokens + GREATEST(
            0.0,
            EXTRACT(EPOCH FROM ((now() + (?::bigint * interval '1 microsecond')) - b.refilled_at))
        ) * ?::double precision
    ) AS avail
FROM varde.rate_limit_bucket b
WHERE b.bucket_key = ?
