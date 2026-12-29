-- Full task state for a repro bundle, whether the task is queued or retained in task_outcome.
SELECT q.task_id, tp.name AS topic, q.identifier::text AS identifier,
       CASE WHEN q.node_id IS NOT NULL THEN 'active'
            ELSE (ARRAY['ready', 'active', 'scheduled', 'suspended'])[q.stage + 1] END AS state,
       q.claims, q.failures, q.priority, q.created_at, NULL::timestamptz AS completed_at,
       q.parent_id, q.root_id, q.batch_id, q.content_type, q.payload,
       q.headers::text AS headers, q.system_meta::text AS system_meta,
       CASE WHEN q.stage = 3 THEN q.suspend_reason END AS last_error,
       NULL::text AS error_signature
FROM varde.run_queue q
JOIN varde.topic tp ON tp.id = q.topic_id
WHERE q.task_id = :task::bigint
UNION ALL
SELECT o.task_id, tp.name AS topic, o.identifier::text AS identifier,
       (ARRAY['succeeded', 'cancelled', 'expired', 'discarded', 'filtered', 'dead_letter'])[o.outcome] AS state,
       o.claims, o.failures, NULL::smallint AS priority, o.created_at, o.completed_at,
       o.parent_id, o.root_id, o.batch_id, o.content_type, o.payload,
       o.headers::text AS headers, o.system_meta::text AS system_meta,
       o.last_error, o.error_signature
FROM varde.task_outcome o
JOIN varde.topic tp ON tp.id = o.topic_id
WHERE o.task_id = :task::bigint AND o.outcome <> 0
LIMIT 1
