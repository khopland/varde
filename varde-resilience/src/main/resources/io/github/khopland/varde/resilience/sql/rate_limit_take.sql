WITH params AS NOT MATERIALIZED (
    SELECT
        ?::text             AS bucket_key,
        ?::double precision AS capacity,
        ?::double precision AS rate_per_sec,
        ?::integer          AS max_tasks,
        now() + (?::bigint * interval '1 microsecond') AS cur_ts
),
upd AS (
    UPDATE varde.rate_limit_bucket b
    SET
        tokens = LEAST(
            p.capacity,
            b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
        ) - LEAST(
            p.max_tasks,
            FLOOR(LEAST(
                p.capacity,
                b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
            ))::integer
        ),
        refilled_at = GREATEST(b.refilled_at, p.cur_ts),
        last_granted = LEAST(
            p.max_tasks,
            FLOOR(LEAST(
                p.capacity,
                b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
            ))::integer
        )
    FROM params p
    WHERE b.bucket_key = p.bucket_key
      AND LEAST(
            p.capacity,
            b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
          ) >= 1.0
    RETURNING b.last_granted AS granted, b.tokens AS avail
)
SELECT granted, avail FROM upd
UNION ALL
SELECT
    0 AS granted,
    LEAST(
        p.capacity,
        b.tokens + GREATEST(0.0, EXTRACT(EPOCH FROM (p.cur_ts - b.refilled_at))) * p.rate_per_sec
    ) AS avail
FROM varde.rate_limit_bucket b
CROSS JOIN params p
WHERE b.bucket_key = p.bucket_key
  AND NOT EXISTS (SELECT 1 FROM upd)
