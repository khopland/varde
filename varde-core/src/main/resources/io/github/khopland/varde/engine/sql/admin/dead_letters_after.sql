SELECT o.*
FROM varde.task_outcome o
WHERE o.outcome = 6 AND o.topic_id = (SELECT t.id FROM varde.topic t WHERE t.name = :topic::text) AND o.task_id > :after::bigint
ORDER BY o.task_id
LIMIT :limit::int
