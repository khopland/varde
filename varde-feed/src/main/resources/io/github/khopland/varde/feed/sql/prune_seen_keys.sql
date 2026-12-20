DELETE FROM varde.feed_seen_key
WHERE (feed_name, partition_name, run_scoped, dedup_key) IN (
    SELECT old.feed_name, old.partition_name, false, old.dedup_key
    FROM varde.feed_partition p
    CROSS JOIN LATERAL (
        SELECT k.feed_name, k.partition_name, k.dedup_key
        FROM varde.feed_seen_key k
        WHERE k.feed_name = p.feed_name AND k.partition_name = p.partition_name AND NOT k.run_scoped
          AND k.seen_at < ?
        ORDER BY k.seen_at
        LIMIT ?
        FOR UPDATE SKIP LOCKED
    ) old
    WHERE p.feed_name = ? AND p.replay_id = ''
    LIMIT ?
)
