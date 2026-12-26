-- Topics that are merged into others. waiting: they have tasks that an index finds; a scheduled one gets ready when it is due.
SELECT o.id, n.id AS target,
       EXISTS (SELECT 1 FROM varde.node x
               WHERE x.stopped_at IS NULL AND x.expires_at > :clock AND (x.topics IS NULL OR o.id = ANY (x.topics))) AS handled,
       EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = o.id AND q.stage = 0 AND q.lane_key IS NULL)
           OR EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = o.id AND q.stage = 0 AND q.lane_key IS NOT NULL)
           OR EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.topic_id = o.id AND q.stage = 3) AS waiting
FROM varde.topic o
JOIN varde.topic n ON n.id = o.merged_into
WHERE o.paused_at IS NULL
