-- Gives the oldest events without a position the next ones, if event_lock.sql took the lock. Each gets a published_at of
-- its own, at least a microsecond after the one before, so readers that go by time see the same order.
WITH head AS MATERIALIZED (
    SELECT f.id, f.last_position, GREATEST(f.last_published_at, :clock) AS base
    FROM varde.feed f
    WHERE f.id = :log::bigint AND current_setting('varde.feed_log', true) = f.id::text
),
numbered AS (
    UPDATE varde.feed_event e
    SET position = h.last_position + n.n, published_at = h.base + n.n * interval '1 microsecond'
    FROM head h
    CROSS JOIN LATERAL (
        SELECT u.position, row_number() OVER (ORDER BY u.position DESC) AS n
        FROM (SELECT e.position FROM varde.feed_event e
              WHERE e.log = h.id AND e.position < 0
              ORDER BY e.position DESC LIMIT :limit::int) u
    ) n
    WHERE e.log = h.id AND e.position = n.position
    RETURNING e.position, e.published_at
)
UPDATE varde.feed f
SET last_position = n.last_position, last_published_at = n.last_published_at
FROM (SELECT max(position) AS last_position, max(published_at) AS last_published_at, count(*) AS events FROM numbered) n
WHERE f.id = :log::bigint AND n.events > 0
RETURNING n.events = :limit::int AS more
