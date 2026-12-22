-- Moves a partition or replay past a page, unless someone moved, paused or completed it since the page was read
UPDATE varde.feed p
SET version = p.version + 1,
    cursor_value = :cursor::text,
    lower_cursor = :lower::text,
    upper_cursor = :upper::text,
    scanned = p.scanned OR :scanned::boolean,
    completed_at = CASE WHEN :completed::boolean THEN :now END,
    items_ingested = p.items_ingested + :ingested::int,
    items_rejected = p.items_rejected + :rejected::int,
    failures = CASE WHEN :healthy::boolean THEN 0 ELSE p.failures END,
    failing_since = CASE WHEN :healthy::boolean THEN NULL ELSE p.failing_since END,
    last_error = CASE WHEN :healthy::boolean THEN NULL ELSE p.last_error END,
    last_polled_at = :now,
    last_moved_at = CASE WHEN :ingested::int > 0 THEN :now ELSE p.last_moved_at END
FROM varde.feed f
WHERE p.id = :id::bigint AND p.version = :version::bigint AND p.paused_at IS NULL AND p.completed_at IS NULL
  AND f.feed_name = p.feed_name AND f.partition_name = '' AND f.paused_at IS NULL
  AND NOT EXISTS (SELECT 1 FROM varde.feed s
                  WHERE s.feed_name = p.feed_name AND s.partition_name = p.replay_of AND s.paused_at IS NOT NULL)
RETURNING {{> columns}}
