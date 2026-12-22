SELECT min(q.run_at)
  FROM varde.run_queue q
  JOIN varde.topic t ON t.id = q.topic_id
 WHERE t.name = ? AND q.identifier = ? AND q.stage = 2
