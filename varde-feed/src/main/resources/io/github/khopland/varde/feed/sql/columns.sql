p.*,
f.skip_failing AS skips,
(p.failures > 0 OR p.last_polled_at IS NULL OR p.last_polled_at < :now - interval '1 minute') AS stale,
-- What a replay reads is its partition, so that holds it too
(f.paused_at IS NOT NULL OR EXISTS (
    SELECT 1 FROM varde.feed s
    WHERE s.feed_name = p.feed_name AND s.partition_name = p.replay_of AND s.paused_at IS NOT NULL)) AS feed_paused
