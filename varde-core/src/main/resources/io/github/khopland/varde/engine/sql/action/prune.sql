-- The oldest have the lowest ids, so no index on the time is needed. By place, since the index on topics ends with the id
-- too, and Postgres could read all of that
DELETE FROM varde.admin_action a
WHERE a.ctid = ANY (ARRAY(
    SELECT x.place
    FROM (SELECT o.ctid AS place, o.at FROM varde.admin_action o ORDER BY o.id LIMIT :limit::int) x
    WHERE x.at <= :now - interval '1 microsecond' * :retention::bigint
))
