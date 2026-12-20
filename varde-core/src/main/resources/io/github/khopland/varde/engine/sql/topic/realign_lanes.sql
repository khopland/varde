-- After a topic's ordering changed: gives each of its tasks the lane and fairness key of the new ordering
-- (FIFO: neither; SINGULAR: the identifier's shard; FAIR: the fairness key and its shard)
UPDATE varde.run_queue q
SET lane_shard   = CASE t.ordering
        WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
        WHEN 2 THEN (hashtext(COALESCE(q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
    END,
    fairness_key = CASE WHEN t.ordering = 2 THEN COALESCE(q.system_meta ->> 'fairness_key', q.identifier) END
FROM varde.topic t
WHERE t.id = ?
  AND q.topic_id = t.id
