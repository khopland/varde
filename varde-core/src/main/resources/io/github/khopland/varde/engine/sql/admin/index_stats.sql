-- Size of the queue's indexes, and how much of each its entries do not explain
SELECT c.relname AS name, x.size, i.indisvalid AS valid,
       CASE WHEN c.reltuples < 0 OR x.size <= 8192 THEN 0
            ELSE GREATEST(0, 1 - (1 + 1.01 * ceil(c.reltuples * (((8 + GREATEST(w.width, 1) + 7) / 8) * 8 + 4) / 7336.8)) * 8192 / x.size)
       END AS bloat
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_class r ON r.oid = i.indrelid
JOIN pg_namespace n ON n.oid = r.relnamespace
CROSS JOIN LATERAL (SELECT pg_relation_size(c.oid) AS size) x
CROSS JOIN LATERAL (
    SELECT COALESCE(sum(s.avg_width), 8)::int AS width
    FROM pg_attribute a
    JOIN pg_stats s ON s.schemaname = n.nspname AND s.tablename = r.relname AND s.attname = a.attname
    WHERE a.attrelid = c.oid
) w
WHERE n.nspname = 'varde' AND r.relname = 'run_queue'
ORDER BY x.size DESC, c.relname
