SELECT s.name FROM varde.schedule s
WHERE s.topic_name = :topic::text OR s.topic_name = ANY (ARRAY(SELECT unnest(t.aliases) FROM varde.topic t WHERE t.name = :topic::text))
ORDER BY s.name LIMIT 10
