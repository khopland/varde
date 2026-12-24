-- Which of these topics have a task that a claim may take. A keyed task counts also when its key is busy. OFFSET 0 keeps
-- Postgres from reading the tasks of all topics at once, which looks cheap to it when it takes the queue for empty.
SELECT t.id
FROM unnest(:topics::int[], :cursors::bigint[]) p(id, cursor)
JOIN varde.topic t ON t.id = p.id AND t.paused_at IS NULL
WHERE EXISTS (SELECT 1 FROM varde.run_queue q
              WHERE q.topic_id = t.id AND q.stage = 0 AND q.lane_key IS NOT NULL
                AND (q.topic_id, q.task_id) > (t.id, p.cursor) OFFSET 0) -- as in after.sql
   -- The same two ranges as in fifo.sql
   OR EXISTS (SELECT 1 FROM varde.run_queue q
              WHERE q.topic_id = t.id AND q.stage = 0 AND q.lane_key IS NULL AND q.node_id IS NULL
                AND q.task_id - (q.priority::bigint << 47) < (p.cursor >> 47) << 47 OFFSET 0)
   OR EXISTS (SELECT 1 FROM varde.run_queue q
              WHERE q.topic_id = t.id AND q.stage = 0 AND q.lane_key IS NULL AND q.node_id IS NULL
                AND q.task_id - (q.priority::bigint << 47) > p.cursor OFFSET 0)
