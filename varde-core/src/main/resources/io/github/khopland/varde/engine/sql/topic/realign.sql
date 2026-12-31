-- After a topic's ordering or replaceable option changed: gives its tasks the columns the new setting needs. Runs again
-- for a while afterwards, for pushes that still read the old setting. Without such a topic it does not touch the queue.
-- Locks target rows first and computes updated columns directly from the locked row so concurrent claims or completions
-- cannot be overwritten by stale snapshot values under READ COMMITTED. A running task keeps a non-negative lane_slot
-- only when its lane_key is already the target key, avoiding unique-index collisions on run_queue_lane_uq.
WITH changed AS MATERIALIZED (
    SELECT t.id, t.ordering, t.replaceable FROM varde.topic t WHERE t.realigned_at > :now - interval '15 minutes'
),
picked AS MATERIALIZED (
    SELECT v.task_id
    FROM changed t
    JOIN varde.run_queue v ON v.topic_id = t.id
    WHERE (SELECT count(*) > 0 FROM changed)
      AND v.task_id > :after::bigint
      AND (v.lane_key IS DISTINCT FROM {{> task/lane_key}}
           OR v.replaceable <> t.replaceable
           OR (t.ordering > 0 AND v.node_id IS NOT NULL AND v.stage <> 1)
           OR v.lane_slot IS DISTINCT FROM (
               CASE WHEN t.ordering = 0 THEN NULL
                    WHEN v.node_id IS NOT NULL THEN
                        CASE WHEN t.ordering = 1 AND v.lane_slot = 0 AND v.lane_key = v.identifier THEN 0
                             WHEN t.ordering = 2 AND v.lane_slot > 0
                                  AND v.lane_key = COALESCE(v.system_meta ->> 'fairness_key', v.identifier) THEN v.lane_slot
                             ELSE -v.task_id END
                    WHEN t.ordering = 1 AND (v.stage = 3 OR (v.stage = 2 AND (v.claims > 0 OR v.lane_slot < 0)))
                         THEN -v.task_id END))
    ORDER BY v.task_id
    LIMIT :limit::int
    FOR UPDATE OF v {{wait}}
),
updated AS (
    UPDATE varde.run_queue v
    SET lane_key    = {{> task/lane_key}},
        replaceable = t.replaceable,
        stage       = CASE WHEN t.ordering > 0 AND v.node_id IS NOT NULL THEN 1 ELSE v.stage END,
        lane_slot   = CASE WHEN t.ordering = 0 THEN NULL
                           WHEN v.node_id IS NOT NULL THEN
                               CASE WHEN t.ordering = 1 AND v.lane_slot = 0 AND v.lane_key = v.identifier THEN 0
                                    WHEN t.ordering = 2 AND v.lane_slot > 0
                                         AND v.lane_key = COALESCE(v.system_meta ->> 'fairness_key', v.identifier) THEN v.lane_slot
                                    ELSE -v.task_id END
                           WHEN t.ordering = 1 AND (v.stage = 3 OR (v.stage = 2 AND (v.claims > 0 OR v.lane_slot < 0)))
                                THEN -v.task_id END
    FROM changed t
    WHERE (SELECT count(*) > 0 FROM changed)
      AND v.topic_id = t.id
      AND v.task_id = ANY (ARRAY(SELECT p.task_id FROM picked p))
    RETURNING v.task_id
)
SELECT count(*)::int AS updated, COALESCE(max(u.task_id), :after::bigint) AS last_id FROM updated u
