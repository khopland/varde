WITH {{> claim/context}},
picked AS MATERIALIZED (
    SELECT o.tid
    -- What has a higher priority than the task at the cursor, then what comes after the cursor
    FROM (SELECT low, high
          FROM (VALUES ('-9223372036854775808'::bigint, (:cursor::bigint >> 47) << 47),
                       (:cursor::bigint + 1, 9223372036854775807)) v(low, high)
          WHERE low < high) r,
         LATERAL (
             SELECT q.ctid AS tid
             FROM varde.run_queue q
             WHERE (SELECT true FROM ctx)
               AND q.topic_id = :topic::int AND q.stage = 0 AND q.lane_key IS NULL
               AND q.task_id - (q.priority::bigint << 47) >= r.low AND q.task_id - (q.priority::bigint << 47) < r.high
               AND q.node_id IS NULL
             ORDER BY q.task_id - (q.priority::bigint << 47)
             LIMIT :limit::int
             FOR UPDATE SKIP LOCKED
         ) o
    LIMIT :limit::int
)
-- The stage stays 0, so that the claim changes no index
UPDATE varde.run_queue q
SET node_id = :node::bigint, claims = q.claims + 1, coalescable = false
WHERE q.ctid = ANY (ARRAY(SELECT p.tid FROM picked p))
RETURNING {{> claim/columns}}
