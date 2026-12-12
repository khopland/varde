WITH doomed AS (
    SELECT e.task_id, e.attempt
    FROM varde.task_attempt_error e
    JOIN varde.topic t ON t.id = e.topic_id
    WHERE e.failed_at < ?::timestamptz - make_interval(days => %s)
      AND NOT EXISTS (SELECT 1 FROM varde.run_queue q WHERE q.task_id = e.task_id)
      AND NOT EXISTS (SELECT 1 FROM varde.dead_letter d WHERE d.task_id = e.task_id)
    ORDER BY e.failed_at
    LIMIT ?
)
DELETE FROM varde.task_attempt_error x
USING doomed d
WHERE x.task_id = d.task_id AND x.attempt = d.attempt
