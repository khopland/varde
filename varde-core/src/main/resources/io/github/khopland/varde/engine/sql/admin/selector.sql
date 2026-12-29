-- The tasks that an admin call means: those in ids, or those that a TaskSelector picks. A NULL parameter picks all.
SELECT q.task_id
FROM varde.{{table}} q
WHERE {{where}}
  AND (:topic::text IS NULL OR q.topic_id = (SELECT x.id FROM varde.topic x WHERE x.name = :topic::text))
  AND (:ids::bigint[] IS NULL OR q.task_id = ANY (:ids::bigint[]))
  AND q.task_id > :after::bigint
  AND (:before::bigint IS NULL OR q.task_id < :before::bigint)
  AND (:identifier::text IS NULL OR q.identifier = :identifier::text)
  AND (:headers::jsonb IS NULL OR q.headers @> :headers::jsonb)
  AND (:created_from::timestamptz IS NULL OR q.created_at >= :created_from::timestamptz)
  AND (:created_to::timestamptz IS NULL OR q.created_at < :created_to::timestamptz)
ORDER BY q.task_id {{direction}}
LIMIT :limit::bigint
