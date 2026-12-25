-- The messages that wait behind the one that each run is being woken for
SELECT q.lane_key, q.task_id, q.created_at, q.payload
  FROM varde.topic t
 CROSS JOIN unnest(:ids::text[]) AS r (id)
 CROSS JOIN LATERAL (
       SELECT m.lane_key, m.task_id, m.created_at, m.payload
         FROM varde.run_queue m
        WHERE m.topic_id = t.id AND m.lane_key = r.id AND m.stage = 0 AND m.content_type = 'bin'
        ORDER BY m.priority DESC, m.task_id
        LIMIT 500) q
 WHERE t.name = :topic::text
