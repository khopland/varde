SELECT c.relname,
       pg_relation_size(c.oid) AS size_bytes,
       i.indisvalid,
       c.reltuples,
       COALESCE((
           SELECT sum(COALESCE(s.avg_width, 8))
           FROM unnest(i.indkey::int2[]) AS k(attnum)
           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
           LEFT JOIN pg_stats s
             ON s.schemaname = n.nspname AND s.tablename = t.relname AND s.attname = a.attname
       ), 8) AS key_width
FROM pg_index i
JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_class t ON t.oid = i.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_am am ON am.oid = c.relam
WHERE n.nspname = 'varde'
  AND t.relname = 'run_queue'
  AND am.amname = 'btree'
ORDER BY c.relname
