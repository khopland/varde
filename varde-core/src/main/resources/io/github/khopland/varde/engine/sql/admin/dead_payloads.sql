-- The payloads of the dead letters that an admin call means, to see whether they decode or to patch them
SELECT o.task_id, o.content_type, o.payload
FROM varde.task_outcome o
WHERE o.outcome = 6 AND o.task_id = ANY (ARRAY({{target}}))
ORDER BY o.task_id
{{lock}}
