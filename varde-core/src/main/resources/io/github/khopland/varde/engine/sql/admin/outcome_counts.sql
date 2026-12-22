SELECT t.name, k.outcome, c.tasks
FROM varde.topic t
CROSS JOIN generate_series(1, 5) k(outcome)
CROSS JOIN LATERAL (
    SELECT count(*) AS tasks
    FROM varde.task_outcome o
    WHERE o.topic_id = t.id AND o.outcome = k.outcome
      AND o.completed_at >= :from::timestamptz AND o.completed_at < :to::timestamptz
) c
WHERE (:topic::text IS NULL OR t.name = :topic::text) AND c.tasks > 0
ORDER BY t.name
