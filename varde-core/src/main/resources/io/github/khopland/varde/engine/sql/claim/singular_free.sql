-- Whether h, the first ready task of its key, may start: no task of the key runs, waits for a retry ahead of it, or
-- blocks the key. The advisory lock only sends concurrent claims to different keys; run_queue_lane_uq guards the key.
CASE WHEN EXISTS (
         SELECT 1 FROM varde.run_queue b
         WHERE b.topic_id = :topic::int AND b.lane_key = h.lane_key AND b.lane_slot IS NOT NULL
           AND (b.stage = 1
                OR (b.stage = 2 AND (b.priority > h.priority OR (b.priority = h.priority AND b.task_id < h.task_id)))
                OR (b.stage = 3 AND (SELECT ctx.lane_blocking FROM ctx) = 2)))
       OR ({{> claim/dead_key}})
     THEN false
     ELSE pg_try_advisory_xact_lock(1001, hashtext(h.lane_key) # :topic::int)
END
