SELECT GREATEST(f.last_position - :position::bigint, 0)
     + (SELECT count(*) FROM varde.feed_event e WHERE e.log = f.id AND e.position < 0)
FROM varde.feed f
WHERE f.id = :log::bigint
