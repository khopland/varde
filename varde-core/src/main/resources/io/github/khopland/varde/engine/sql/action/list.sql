-- What was done by hand, latest first, with the ids of some of the tasks
SELECT a.id, a.at, a.action, a.topic, a.batch_id, a.who, a.node, a.detail, a.tasks,
       a.task_ids[{{first}}:{{last}}] AS task_ids, a.copy_ids[{{first}}:{{last}}] AS copy_ids
FROM varde.admin_action a
WHERE {{where}} AND (:before::bigint IS NULL OR a.id < :before::bigint)
ORDER BY a.id DESC
LIMIT :limit::int
