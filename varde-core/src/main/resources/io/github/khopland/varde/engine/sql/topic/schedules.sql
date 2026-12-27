SELECT s.name FROM varde.schedule s WHERE s.topic_name = :topic::text ORDER BY s.name LIMIT 10
