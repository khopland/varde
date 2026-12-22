-- After a topic's ordering or replaceable option changed: gives its tasks the columns the new setting needs. Runs again
-- for a while afterwards, for pushes that still read the old setting. Without such a topic it does not touch the queue.
WITH changed AS MATERIALIZED (
    SELECT t.id, t.ordering, t.replaceable FROM varde.topic t WHERE t.realigned_at > :now - interval '15 minutes'
)
UPDATE varde.run_queue v
SET lane_key    = x.lane_key,
    replaceable = t.replaceable,
    stage       = x.stage,
    lane_slot   = x.lane_slot
FROM changed t
CROSS JOIN LATERAL (
    SELECT c.*, CASE WHEN (t.ordering > 0 AND c.stage = 1) OR (t.ordering = 1 AND (c.stage = 3 OR (c.stage = 2 AND c.claims > 0)))
                     THEN -c.task_id END AS lane_slot
    FROM (SELECT v.task_id, v.claims, CASE WHEN v.node_id IS NOT NULL THEN 1 ELSE v.stage END AS stage,
                 {{> task/lane_key}} AS lane_key
          FROM varde.run_queue v
          WHERE v.topic_id = t.id) c
) x
WHERE (SELECT count(*) > 0 FROM changed)
  AND v.task_id = x.task_id
  AND (v.lane_key IS DISTINCT FROM x.lane_key OR v.replaceable <> t.replaceable
       OR (v.lane_slot IS DISTINCT FROM x.lane_slot AND COALESCE(v.lane_slot, -1) < 0))
