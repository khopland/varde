-- Finished tasks of a topic, newest first
SELECT o.*, o.system_meta ->> 'discard_reason' AS discard_reason, o.system_meta ->> 'discarded_by' AS discarded_by
FROM varde.topic t
CROSS JOIN unnest(:outcomes::smallint[]) k
CROSS JOIN LATERAL (
    SELECT x.*
    FROM varde.task_outcome x
    WHERE x.topic_id = t.id AND x.outcome = k
      AND x.completed_at >= COALESCE(:from::timestamptz, '-infinity') AND x.completed_at < COALESCE(:to::timestamptz, 'infinity')
      AND (x.completed_at, x.task_id) < (COALESCE(:before_time::timestamptz, 'infinity'), COALESCE(:before_id::bigint, 0))
    ORDER BY x.completed_at DESC, x.task_id DESC
    LIMIT :limit::int
) o
WHERE t.name = :topic::text
ORDER BY o.completed_at DESC, o.task_id DESC
LIMIT :limit::int
