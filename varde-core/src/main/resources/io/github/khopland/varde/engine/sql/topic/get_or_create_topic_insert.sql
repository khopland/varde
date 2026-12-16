WITH ins AS (
    INSERT INTO varde.topic (name, created_at)
    SELECT ?::text, now() + (?::bigint * interval '1 microsecond')
    WHERE NOT EXISTS (SELECT 1 FROM varde.topic WHERE name = ?)
    ON CONFLICT (name) DO NOTHING
    RETURNING id
)
SELECT id FROM ins
UNION ALL
SELECT id FROM varde.topic WHERE name = ?
LIMIT 1
