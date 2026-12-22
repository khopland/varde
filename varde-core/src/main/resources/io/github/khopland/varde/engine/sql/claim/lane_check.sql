-- The claim before this did not see what blocked a key after it started. Its tasks of such keys go back; no more can
-- come, because each key runs only the task that this transaction claimed.
WITH ctx AS MATERIALIZED (SELECT t.lane_blocking FROM varde.topic t WHERE t.id = :topic::int)
UPDATE varde.run_queue h
SET node_id = NULL, claims = h.claims - 1, stage = 0, lane_slot = NULL
WHERE h.task_id = ANY (current_setting('varde.claimed')::bigint[])
  AND (({{> claim/dead_key}})
       OR ((SELECT ctx.lane_blocking FROM ctx) = 2 AND EXISTS (
           -- stage > 2 instead of = 3, because that could use the index over all suspended tasks
           SELECT 1 FROM varde.run_queue b
           WHERE b.topic_id = :topic::int AND b.lane_key = h.lane_key AND b.lane_slot < 0 AND b.stage > 2)))
RETURNING h.task_id
