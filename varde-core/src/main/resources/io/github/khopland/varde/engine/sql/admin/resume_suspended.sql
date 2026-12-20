WITH target AS (%s),
-- The newest never-claimed COALESCE task per key goes on absorbing pushes, unless a task pushed after the
-- suspension already does (run_queue_coalesce_uq allows one). The others run as separate tasks.
merging AS (
    SELECT DISTINCT ON (q.topic_id, q.identifier) q.task_id
    FROM varde.run_queue q
    WHERE q.task_id IN (SELECT task_id FROM target)
      AND q.state = 3
      AND q.coalescable
      AND q.claims = 0
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue w
          WHERE w.topic_id = q.topic_id
            AND w.identifier = q.identifier
            AND w.coalescable
            AND w.claims = 0
            AND w.state IN (0, 2)
      )
    ORDER BY q.topic_id, q.identifier, q.task_id DESC
),
upd AS (
    UPDATE varde.run_queue q
    SET state          = 0,
        suspend_reason = NULL,
        run_at         = ?,
        coalescable    = q.coalescable
            AND (q.claims > 0 OR (? AND q.task_id IN (SELECT m.task_id FROM merging m))),
        lane_shard     = CASE t.ordering
            WHEN 1 THEN (hashtext(q.identifier) & 63)::smallint
            WHEN 2 THEN (hashtext(COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier)) & 63)::smallint
        END,
        fairness_key   = CASE WHEN t.ordering = 2
            THEN COALESCE(q.fairness_key, q.system_meta ->> 'fairness_key', q.identifier) END
    FROM varde.topic t
    WHERE q.task_id IN (SELECT task_id FROM target)
      AND q.state = 3
      AND t.id = q.topic_id
    RETURNING q.topic_id AS tid
)
SELECT tid, count(*)::int
FROM upd
GROUP BY tid
