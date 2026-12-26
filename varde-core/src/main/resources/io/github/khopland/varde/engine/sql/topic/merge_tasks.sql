-- Moves a piece of a topic's tasks to the one it is merged into, the oldest first, so that those of a key stay in order.
-- Waits until none runs. A task whose dedup key is taken there comes along without it.
WITH picked AS MATERIALIZED (
    SELECT q.task_id
    FROM varde.run_queue q
    WHERE q.topic_id = :topic::int AND q.node_id IS NULL
      AND NOT EXISTS (SELECT 1 FROM varde.run_queue r WHERE r.topic_id = :topic::int AND r.node_id IS NOT NULL)
    ORDER BY q.task_id
    LIMIT :limit::int
    FOR UPDATE
)
UPDATE varde.run_queue v
SET topic_id    = t.id,
    lane_key    = {{> task/lane_key}},
    lane_slot   = CASE WHEN t.ordering = 1 AND (v.stage = 3 OR (v.stage = 2 AND v.claims > 0)) THEN -v.task_id END,
    replaceable = t.replaceable,
    coalescable = false,
    dedup_key   = CASE WHEN NOT d.taken THEN v.dedup_key END,
    dedup_until = CASE WHEN NOT d.taken THEN v.dedup_until END,
    system_meta = jsonb_build_object('key_topic', o.first_name) || COALESCE(v.system_meta, '{}')
FROM picked p
JOIN varde.topic o ON o.id = :topic::int
JOIN varde.topic t ON t.id = o.merged_into
CROSS JOIN LATERAL (
    SELECT EXISTS (SELECT 1 FROM varde.run_queue r JOIN varde.run_queue m ON m.task_id = p.task_id
                   WHERE r.topic_id = t.id AND r.dedup_key = m.dedup_key) AS taken
) d
WHERE v.task_id = p.task_id
RETURNING v.task_id
