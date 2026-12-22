-- Keeps out other numbering and deleting while there are events to number. A later statement looks them up, because this
-- one's snapshot has not seen what the previous holder of the lock numbered.
SELECT set_config('varde.feed_log', f.id::text, true)
FROM (SELECT f.id FROM varde.feed f
      WHERE f.id = :log::bigint
        AND EXISTS (SELECT 1 FROM varde.feed_event e WHERE e.log = :log::bigint AND e.position < 0)
      FOR NO KEY UPDATE) f
