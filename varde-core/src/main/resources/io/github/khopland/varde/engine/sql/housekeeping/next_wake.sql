-- When the housekeeper has something to do again: a due task, an expiring task, or a node whose lease ends
SELECT :now AS now, LEAST(
    -- Not min(), for which Postgres 15 and 16 may read the whole index
    (SELECT q.run_at FROM varde.run_queue q WHERE q.stage = 2 ORDER BY q.run_at LIMIT 1),
    (SELECT q.expires_at FROM varde.run_queue q
     WHERE q.expires_at IS NOT NULL AND q.stage IN (0, 2) AND q.node_id IS NULL ORDER BY q.expires_at LIMIT 1),
    (SELECT min(n.expires_at) FROM varde.node n WHERE n.stopped_at IS NULL)) AS wake_at
