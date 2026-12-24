-- Events beside a position, with the state of their log. One statement, so that no event is deleted between the two.
-- The limit is a subselect because of prune_keys.sql.
SELECT f.trimmed_position, f.last_position, f.created_at, e.*
FROM varde.feed f
LEFT JOIN LATERAL (
    SELECT e.position, e.event_id, e.event_key, e.content_type, e.payload, e.appended_at, e.published_at
    FROM varde.feed_event e
    WHERE e.log = f.id AND e.position > :after::bigint AND e.position <= :upto::bigint
    ORDER BY e.position {{order}}
    LIMIT (SELECT :limit::int)
) e ON true
WHERE f.id = :log::bigint
ORDER BY e.position {{order}}
