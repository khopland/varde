SELECT (h.entry ->> 'id')::bigint AS id, h.entry ->> 'partitionName' AS partition_name, h.entry ->> 'action' AS action,
       h.entry ->> 'detail' AS detail, (h.entry ->> 'occurredAt')::timestamptz AS occurred_at
FROM varde.feed f
CROSS JOIN LATERAL jsonb_array_elements(f.history) WITH ORDINALITY AS h(entry, n)
WHERE f.feed_name = :feed::text AND f.partition_name = ''
ORDER BY h.n
LIMIT :limit::int
