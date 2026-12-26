SELECT NOT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = :topic::int) AS empty
