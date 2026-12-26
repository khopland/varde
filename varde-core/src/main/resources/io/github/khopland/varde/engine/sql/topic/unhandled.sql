-- Topics with ready tasks that no living node handles. Counts up to :most tasks of each, and says how long the first has
-- waited. A paused topic waits for whoever paused it. A node without a list of topics may handle any.
-- The tasks of a topic that is merged into another one move there.
WITH unhandled AS MATERIALIZED (
    SELECT t.id, t.name
    FROM varde.topic t
    WHERE t.paused_at IS NULL
      AND NOT EXISTS (SELECT 1 FROM varde.topic n WHERE n.id = t.merged_into)
      AND NOT EXISTS (
          SELECT 1
          FROM varde.node n
          WHERE n.stopped_at IS NULL AND n.expires_at > :clock AND (n.topics IS NULL OR t.id = ANY (n.topics)))
)
SELECT u.name, w.tasks, (EXTRACT(EPOCH FROM :now - w.waiting_since) * 1000)::bigint AS waited_ms
FROM unhandled u
CROSS JOIN LATERAL (
    SELECT count(*)::int AS tasks, min(r.run_at) AS waiting_since
    FROM (
        (SELECT q.run_at FROM varde.run_queue q
         WHERE q.topic_id = u.id AND q.stage = 0 AND q.lane_key IS NULL AND q.node_id IS NULL LIMIT :most::int)
        UNION ALL
        (SELECT q.run_at FROM varde.run_queue q
         WHERE q.topic_id = u.id AND q.stage = 0 AND q.lane_key IS NOT NULL AND q.node_id IS NULL LIMIT :most::int)
        LIMIT :most::int
    ) r
) w
WHERE w.tasks > 0
ORDER BY u.name
