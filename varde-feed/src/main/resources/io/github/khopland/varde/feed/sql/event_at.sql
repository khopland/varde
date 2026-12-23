-- The position before the first event published at or after a time. published_at grows with the position, so this halves
-- the range until one position is left.
WITH RECURSIVE search(low, high) AS (
    SELECT f.trimmed_position, f.last_position FROM varde.feed f WHERE f.id = :log::bigint
    UNION ALL
    SELECT CASE WHEN e.published_at < :time::timestamptz THEN s.middle ELSE s.low END,
           CASE WHEN e.published_at < :time::timestamptz THEN s.high ELSE s.middle - 1 END
    FROM (SELECT s.low, s.high, (s.low + s.high + 1) / 2 AS middle FROM search s WHERE s.low < s.high) s
    LEFT JOIN LATERAL (
        SELECT v.published_at FROM varde.feed_event v WHERE v.log = :log::bigint AND v.position = s.middle LIMIT 1
    ) e ON true
)
SELECT min(s.low) FROM search s WHERE s.low = s.high
