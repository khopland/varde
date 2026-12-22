SELECT q.run_at, :now AS now
FROM varde.run_queue q
JOIN varde.topic t ON t.id = q.topic_id
WHERE t.name = :topic::text AND q.stage = 2
ORDER BY q.run_at
LIMIT 1
