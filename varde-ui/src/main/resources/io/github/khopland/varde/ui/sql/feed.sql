SELECT json_build_object(
    'summary', (
        SELECT s FROM (
            {{> feed_summary}}
              AND f.id = feed.id
            GROUP BY f.id
        ) s),
    'partitions', (
        SELECT COALESCE(json_agg(p), '[]') FROM (
            SELECT partition_name AS "partitionName", cursor_value AS "cursorValue", version, paused_at IS NOT NULL AS paused,
                   items_ingested AS "itemsIngested", items_rejected AS "itemsRejected", failures,
                   failing_since AS "failingSince", last_error AS "lastError", last_polled_at AS "lastPolledAt",
                   last_moved_at AS "lastMovedAt"
            FROM varde.feed
            WHERE feed_name = :feed::text AND partition_name <> '' AND replay_of IS NULL
            ORDER BY partition_name
            LIMIT 1000
        ) p),
    'replays', (
        SELECT COALESCE(json_agg(r), '[]') FROM (
            SELECT split_part(partition_name, '/', 2) AS id, replay_of AS "partitionName", lower_cursor AS "fromCursor",
                   upper_cursor AS "toCursor", cursor_value AS "currentCursor",
                   CASE WHEN cancelled THEN 'CANCELLED' WHEN completed_at IS NULL THEN 'RUNNING' ELSE 'COMPLETED' END AS status,
                   items_ingested AS "itemsReplayed", created_at AS "createdAt", completed_at AS "finishedAt"
            FROM varde.feed
            WHERE feed_name = :feed::text AND replay_of IS NOT NULL
            ORDER BY created_at DESC
            LIMIT 50
        ) r),
    'history', feed.history)
FROM varde.feed
WHERE feed.feed_name = :feed::text AND feed.partition_name = '' AND feed.feed_name NOT LIKE '~%'
