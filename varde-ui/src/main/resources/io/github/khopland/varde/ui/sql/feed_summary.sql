SELECT f.feed_name AS "feedName", f.paused_at IS NOT NULL AS "paused", f.skip_failing AS "skipFailing",
       count(p.id) AS "partitionCount", count(p.paused_at) AS "pausedPartitions",
       count(*) FILTER (WHERE p.failures > 0) AS "failingPartitions",
       COALESCE(sum(p.items_ingested), 0) AS "itemsIngested", COALESCE(sum(p.items_rejected), 0) AS "itemsRejected",
       max(p.last_polled_at) AS "lastPolledAt", max(p.last_moved_at) AS "lastMovedAt",
       GREATEST(f.created_at, f.paused_at, max(p.last_polled_at)) AS "updatedAt"
FROM varde.feed f
LEFT JOIN varde.feed p ON p.feed_name = f.feed_name AND p.partition_name <> '' AND p.replay_of IS NULL
WHERE f.partition_name = '' AND f.feed_name NOT LIKE '~%' -- a published feed's own row
