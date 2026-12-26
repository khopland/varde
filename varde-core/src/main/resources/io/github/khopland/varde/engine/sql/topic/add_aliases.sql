UPDATE varde.topic t
SET aliases = ARRAY(SELECT DISTINCT a.name FROM unnest(t.aliases || :aliases::text[]) a(name) WHERE a.name <> t.name ORDER BY a.name)
WHERE t.id = :topic::int
