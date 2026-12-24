-- Deletes some of the oldest events, if they are too old and no other node is at it. published_at grows with the
-- position, so what is too old is a prefix of the log. Its ends are subselects, because a join could read all events when
-- the statistics say that there are none. The limit is one because of prune_keys.sql.
WITH head AS MATERIALIZED (
    SELECT f.id, f.trimmed_position FROM varde.feed f WHERE f.id = :log::bigint FOR NO KEY UPDATE SKIP LOCKED
),
old AS MATERIALIZED (
    SELECT max(o.position) AS position
    FROM head h
    CROSS JOIN LATERAL (
        SELECT e.position, e.published_at FROM varde.feed_event e
        WHERE e.log = h.id AND e.position > h.trimmed_position
        ORDER BY e.position LIMIT (SELECT :limit::int)
    ) o
    WHERE o.published_at < :now - interval '1 microsecond' * :retention_us::bigint
),
gone AS (
    DELETE FROM varde.feed_event e
    WHERE e.log = :log::bigint AND e.position > (SELECT h.trimmed_position FROM head h) AND e.position <= (SELECT o.position FROM old o)
    RETURNING 1
),
trimmed AS (
    UPDATE varde.feed f SET trimmed_position = o.position FROM old o WHERE f.id = :log::bigint AND o.position IS NOT NULL
)
SELECT count(*) FROM gone
