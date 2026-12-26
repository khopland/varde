-- A topic whose name is an alias of another one gives up the name, and its tasks move there. It stays, since a producer that
-- knows its id may still push to it. No topic can be declared with a ~ in its name.
WITH retired AS (
    UPDATE varde.topic o
    SET name = o.name || '~' || o.id, first_name = COALESCE(o.first_name, o.name), aliases = '{}', merged_into = n.id
    FROM varde.topic n
    WHERE n.aliases <> '{}' AND o.name = ANY (n.aliases) AND o.id <> n.id
    RETURNING o.id, o.first_name, n.id AS target, n.name
), further AS (
    UPDATE varde.topic m SET merged_into = r.target FROM retired r WHERE m.merged_into = r.id
)
SELECT r.first_name, r.name FROM retired r
