-- After a topic's ordering changed: gives each of its tasks the lane and fairness key of the new ordering
-- (FIFO: neither; SINGULAR: the identifier's shard; FAIR: the fairness key and its shard).
-- Locks rows in task_id order to avoid deadlocking with concurrent worker statements.
WITH target AS (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = ?
    ORDER BY q.task_id ASC
    FOR UPDATE
)
UPDATE varde.run_queue q
SET lane_shard   = CASE t.ordering
        WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
        WHEN 2 THEN (hashtext(COALESCE(q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
    END,
    fairness_key = CASE WHEN t.ordering = 2 THEN COALESCE(q.system_meta ->> 'fairness_key', q.identifier) END
FROM target tg
JOIN varde.topic t ON t.id = ?
WHERE q.task_id = tg.task_id
