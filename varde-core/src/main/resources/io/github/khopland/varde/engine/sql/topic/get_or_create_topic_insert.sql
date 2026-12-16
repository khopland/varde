WITH ts AS (
    SELECT now() + (?::bigint * interval '1 microsecond') AS now_ts
),
ins AS (
    INSERT INTO varde.topic (name, created_at, paused_at, paused_reason)
    SELECT ?::text,
           ts.now_ts,
           CASE WHEN ?::boolean THEN ts.now_ts ELSE NULL END,
           CASE WHEN ?::boolean THEN 'Started paused' ELSE NULL END
    FROM ts
    WHERE NOT EXISTS (SELECT 1 FROM varde.topic WHERE name = ?)
    ON CONFLICT (name) DO NOTHING
    RETURNING id
)
SELECT id FROM ins
UNION ALL
SELECT id FROM varde.topic WHERE name = ?
LIMIT 1
