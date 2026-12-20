INSERT INTO varde.feed_seen_key AS seen (feed_name, partition_name, run_scoped, dedup_key, seen_at)
SELECT ?, ?, false, k, ?
FROM unnest(?::text[]) AS k
ON CONFLICT (feed_name, run_scoped, partition_name, dedup_key) DO UPDATE
SET seen_at = EXCLUDED.seen_at
WHERE seen.seen_at < ?
RETURNING dedup_key, (xmax = 0) AS inserted
