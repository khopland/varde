SELECT t.name, COALESCE(q.ready, 0) AS ready, COALESCE(q.active, 0) AS active, COALESCE(q.scheduled, 0) AS scheduled,
       COALESCE(q.suspended, 0) AS suspended, COALESCE(d.dead, 0) AS dead_letter,
       COALESCE(q.failing, 0) + COALESCE(d.dead, 0) AS failing, q.oldest_ready_at,
       LEAST(q.oldest_failing_at, d.oldest_dead_at) AS oldest_failing_at, :now AS taken_at
FROM varde.topic t
LEFT JOIN (
    SELECT x.topic_id,
           count(*) FILTER (WHERE x.stage = 0 AND x.node_id IS NULL) AS ready,
           count(*) FILTER (WHERE x.node_id IS NOT NULL) AS active,
           count(*) FILTER (WHERE x.stage = 2) AS scheduled,
           count(*) FILTER (WHERE x.stage = 3) AS suspended,
           count(*) FILTER (WHERE x.failures > 0) AS failing,
           min(x.created_at) FILTER (WHERE x.stage = 0 AND x.node_id IS NULL) AS oldest_ready_at,
           min(x.first_failed_at) FILTER (WHERE x.failures > 0) AS oldest_failing_at
    FROM varde.run_queue x
    GROUP BY x.topic_id
) q ON q.topic_id = t.id
LEFT JOIN (
    SELECT o.topic_id, count(*) AS dead, min(o.completed_at) AS oldest_dead_at
    FROM varde.task_outcome o
    WHERE o.outcome = 6
    GROUP BY o.topic_id
) d ON d.topic_id = t.id
WHERE :topic::text IS NULL OR t.name = :topic::text
ORDER BY t.name
