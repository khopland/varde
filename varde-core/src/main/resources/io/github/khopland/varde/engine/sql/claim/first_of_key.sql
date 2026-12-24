-- The key's first ready task, which may be one that was left out
k, LATERAL (
    SELECT q.lane_key, q.ctid AS tid, q.priority, q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NOT NULL AND q.lane_key = k.lane_key
    ORDER BY q.priority DESC, q.task_id
    LIMIT 1) h
