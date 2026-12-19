INSERT INTO varde.feed_run_seen_key (feed_name, partition_name, dedup_key)
SELECT ?, ?, k
FROM unnest(?::text[]) AS k
ON CONFLICT (feed_name, partition_name, dedup_key) DO NOTHING
RETURNING dedup_key
