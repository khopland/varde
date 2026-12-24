-- Gives the oldest events without a position the next ones, if event_lock.sql took the lock. Each gets a published_at of
-- its own, at least a microsecond after the one before, so readers that go by time see the same order. The oldest event
-- has the highest of the negative positions. The lowest of them is looked up in a subselect, because a join could read all
-- events when the statistics say that there are none. The limit is one because of prune_keys.sql.
WITH head AS MATERIALIZED (
    SELECT f.id, f.last_position, GREATEST(f.last_published_at, :clock) AS base
    FROM varde.feed f
    WHERE f.id = :log::bigint AND current_setting('varde.feed_log', true) = f.id::text
),
oldest AS MATERIALIZED (
    SELECT array_agg(u.position ORDER BY u.position) AS positions, count(*) + 1 AS above
    FROM head h
    CROSS JOIN LATERAL (
        SELECT e.position FROM varde.feed_event e
        WHERE e.log = h.id AND e.position < 0
        ORDER BY e.position DESC LIMIT (SELECT :limit::int)
    ) u
),
numbered AS (
    UPDATE varde.feed_event e
    SET position = h.last_position + o.above - width_bucket(e.position, o.positions),
        published_at = h.base + (o.above - width_bucket(e.position, o.positions)) * interval '1 microsecond'
    FROM head h, oldest o
    WHERE e.log = :log::bigint AND e.position < 0 AND e.position >= (SELECT a.positions[1] FROM oldest a)
    RETURNING e.position, e.published_at
)
UPDATE varde.feed f
SET last_position = n.last_position, last_published_at = n.last_published_at
FROM (SELECT max(position) AS last_position, max(published_at) AS last_published_at, count(*) AS events FROM numbered) n
WHERE f.id = :log::bigint AND n.events > 0
RETURNING n.events = :limit::int AS more
