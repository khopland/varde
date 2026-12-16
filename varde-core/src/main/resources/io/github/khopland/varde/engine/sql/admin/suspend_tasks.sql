WITH target AS (%s),
upd AS (
    UPDATE varde.run_queue q
    SET state          = 3,
        suspend_reason = ?
    WHERE q.task_id IN (SELECT task_id FROM target)
      AND q.state IN (0, 2)
    RETURNING q.topic_id AS tid
)
SELECT tid, count(*)::int
FROM upd
GROUP BY tid
