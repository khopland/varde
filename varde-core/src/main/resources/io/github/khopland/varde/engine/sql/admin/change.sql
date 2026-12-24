-- Changes queued tasks that do not run
WITH target AS MATERIALIZED (
    {{target}}
    FOR UPDATE OF q {{wait}}
)
UPDATE varde.run_queue q
SET {{set}}
FROM varde.topic t
WHERE t.id = q.topic_id AND q.task_id = ANY (ARRAY(SELECT x.task_id FROM target x))
RETURNING q.task_id, q.topic_id
