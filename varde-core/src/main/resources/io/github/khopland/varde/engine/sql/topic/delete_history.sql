-- A piece of a deleted topic's finished tasks; returns their outcomes
DELETE FROM varde.task_outcome o
WHERE o.ctid = ANY (ARRAY(SELECT x.ctid FROM varde.task_outcome x WHERE x.topic_id = :topic::int LIMIT :limit::int))
RETURNING o.outcome
