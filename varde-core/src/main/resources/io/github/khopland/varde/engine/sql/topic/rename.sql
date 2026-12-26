UPDATE varde.topic t SET name = :name::text, first_name = COALESCE(t.first_name, t.name) WHERE t.id = :topic::int
