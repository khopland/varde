WITH base AS (
    SELECT (COALESCE(?::timestamptz, now() + ?::bigint * interval '1 microsecond') AT TIME ZONE 'UTC')::date
        AS today
)
SELECT par.parent, base.today + k AS day
FROM base
CROSS JOIN generate_series(-?::int, ?::int) AS k
CROSS JOIN (VALUES ('task_body'), ('task_outcome')) AS par(parent)
WHERE NOT EXISTS (
    SELECT 1
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'varde'
      AND c.relname = par.parent || '_' || to_char(base.today + k, 'YYYYMMDD')
)
ORDER BY par.parent, day
