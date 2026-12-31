-- Groups dead letters of one topic by normalized error signature, largest groups first. The sample is the task that was pushed
-- last: to find the one that died last, Postgres would have to sort them all.
WITH groups AS (
    SELECT COALESCE(o.error_signature, split_part(o.last_error, ':', 1), 'unknown') AS signature,
           count(*)::bigint AS tasks,
           min(o.completed_at) AS oldest_dead_at,
           max(o.completed_at) AS newest_dead_at,
           max(o.task_id) AS sample_task_id
    FROM varde.task_outcome o
    WHERE o.topic_id = (SELECT id FROM varde.topic WHERE name = :topic::text)
      AND o.outcome = 6
    GROUP BY 1
    ORDER BY tasks DESC, newest_dead_at DESC
    LIMIT :limit::int
)
SELECT g.signature, g.tasks, g.oldest_dead_at, g.newest_dead_at, g.sample_task_id,
       s.identifier AS sample_identifier, s.last_error AS sample_error
FROM groups g
JOIN varde.task_outcome s ON s.task_id = g.sample_task_id
ORDER BY g.tasks DESC, g.newest_dead_at DESC
