WITH picked AS (
    SELECT q.ctid AS tid, q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = ?
      AND q.state = 0
      AND q.lane_shard IS NULL
      AND EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = ? AND t.paused_at IS NULL)
    ORDER BY q.priority DESC, q.task_id ASC
    LIMIT ?
    FOR UPDATE SKIP LOCKED
),
claimed AS (
    UPDATE varde.run_queue q
    SET state   = 1,
        node_id = ?,
        claims  = q.claims + 1
    WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
    RETURNING q.task_id, q.created_at, q.identifier, q.claims, q.failures,
              q.content_type, q.payload, q.headers, q.system_meta, q.parent_id, q.root_id
)
SELECT c.task_id, c.created_at, c.identifier, c.claims, c.failures,
       c.content_type, c.payload, c.headers, c.system_meta, c.parent_id, c.root_id
FROM claimed c
ORDER BY c.task_id ASC
