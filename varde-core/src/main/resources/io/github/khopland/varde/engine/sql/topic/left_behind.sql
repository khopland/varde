-- Deleted topics that still have finished tasks, because the node that deleted them stopped halfway. Goes from one topic to
-- the next in the index, past all tasks between them.
WITH RECURSIVE found AS (
    SELECT min(o.topic_id) AS id FROM varde.task_outcome o
    UNION ALL
    SELECT (SELECT min(o.topic_id) FROM varde.task_outcome o WHERE o.topic_id > f.id) FROM found f WHERE f.id IS NOT NULL
)
SELECT f.id FROM found f WHERE NOT EXISTS (SELECT 1 FROM varde.topic t WHERE t.id = f.id) AND f.id IS NOT NULL
