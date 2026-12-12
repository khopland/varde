SELECT t.name, o.outcome, count(*)
FROM varde.task_outcome o
JOIN varde.topic t ON t.id = o.topic_id
WHERE o.completed_at >= ? AND o.completed_at < ?%s
GROUP BY t.name, o.outcome
ORDER BY t.name
