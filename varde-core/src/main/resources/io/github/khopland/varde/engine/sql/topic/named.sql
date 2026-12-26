-- The topics that have, or had, one of these names
SELECT t.id, t.name, t.aliases FROM varde.topic t WHERE t.name = ANY (:names::text[]) OR t.aliases && :names::text[] ORDER BY t.id
