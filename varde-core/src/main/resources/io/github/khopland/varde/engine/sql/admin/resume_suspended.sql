WITH target AS (%s),
upd AS (
    UPDATE varde.run_queue q
    SET state          = 0,
        suspend_reason = NULL,
        run_at         = ?
    WHERE q.task_id IN (SELECT task_id FROM target)
      AND q.state = 3
    RETURNING q.topic_id AS tid
)
SELECT tid, count(*)::int
FROM upd
GROUP BY tid
