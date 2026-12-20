INSERT INTO varde.feed_seen_key (feed_name, partition_name, run_scoped, dedup_key)
SELECT ?, ?, true, k
FROM unnest(?::text[]) AS k
ON CONFLICT (feed_name, run_scoped, partition_name, dedup_key) DO NOTHING
RETURNING dedup_key
