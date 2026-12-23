-- Topics whose tasks wait, the longest wait first. Looks at the first :most ready tasks of each topic, and tells which of
-- them has waited the longest.
SELECT t.name, w.tasks, w.task_id, w.waiting_since,
       w.running + (SELECT count(*)::int
                    FROM (SELECT 1 FROM varde.run_queue k
                          WHERE k.topic_id = t.id AND k.lane_slot IS NOT NULL AND k.stage = 1 LIMIT :most::int) k) AS running
FROM varde.topic t
CROSS JOIN LATERAL (
    SELECT count(*) FILTER (WHERE r.node_id IS NULL)::int AS tasks, count(*) FILTER (WHERE r.node_id IS NOT NULL)::int AS running,
           min(r.run_at) FILTER (WHERE r.node_id IS NULL) AS waiting_since,
           (array_agg(r.task_id ORDER BY r.run_at, r.priority DESC, r.task_id) FILTER (WHERE r.node_id IS NULL))[1] AS task_id
    FROM (
        (SELECT q.task_id, q.run_at, q.priority, q.node_id FROM varde.run_queue q
         WHERE q.topic_id = t.id AND q.stage = 0 AND q.lane_key IS NULL
         ORDER BY q.task_id - (q.priority::bigint << 47) LIMIT :most::int)
        UNION ALL
        (SELECT q.task_id, q.run_at, q.priority, q.node_id FROM varde.run_queue q
         WHERE q.topic_id = t.id AND q.stage = 0 AND q.lane_key IS NOT NULL
         ORDER BY q.lane_key, q.priority DESC, q.task_id LIMIT :most::int)
    ) r
) w
WHERE w.waiting_since <= :now - make_interval(secs => :patience_ms::bigint / 1000.0)
ORDER BY w.waiting_since, t.name
LIMIT :topics::int
