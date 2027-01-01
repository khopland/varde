-- The payloads of the tasks that an admin call means, to see whether they decode
SELECT x.task_id, x.content_type, x.payload
FROM varde.{{table}} x
WHERE x.task_id = ANY (ARRAY({{target}}))
ORDER BY x.task_id
