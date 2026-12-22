UPDATE varde.feed p
SET items_ingested = p.items_ingested + :count::int, last_moved_at = :now
WHERE p.id = :id::bigint
