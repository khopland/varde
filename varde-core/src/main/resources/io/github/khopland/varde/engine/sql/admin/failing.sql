-- Topics of which :least tasks or more have failed and wait for another attempt, among the :most tasks that are due first
SELECT t.name, f.tasks, f.failing_since, f.task_id
FROM (
    SELECT q.topic_id, count(*)::int AS tasks, min(q.first_failed_at) AS failing_since, min(q.task_id) AS task_id
    FROM (SELECT s.topic_id, s.task_id, s.first_failed_at, s.failures FROM varde.run_queue s
          WHERE s.stage = 2 ORDER BY s.run_at LIMIT :most::int) q
    WHERE q.failures > 0
    GROUP BY q.topic_id
    HAVING count(*) >= :least::int
) f
JOIN varde.topic t ON t.id = f.topic_id
WHERE t.paused_at IS NULL
ORDER BY f.tasks DESC, t.name
LIMIT :topics::int
