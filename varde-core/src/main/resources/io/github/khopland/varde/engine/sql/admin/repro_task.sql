SELECT t.task_id, t.topic, t.identifier, t.state, t.priority, t.claims, t.failures,
       t.created_at, t.run_at, t.expires_at, t.completed_at, t.parent_id, t.root_id, t.batch_id,
       t.last_error, t.content_type, t.payload, t.headers::text AS headers_json,
       t.system_meta::text AS system_meta_json
FROM (
    SELECT q.task_id, tp.name AS topic, q.identifier::text AS identifier,
           CASE WHEN q.node_id IS NOT NULL THEN 'active'
                ELSE (ARRAY['ready', 'active', 'scheduled', 'suspended'])[q.stage + 1] END AS state,
           q.priority, q.claims, q.failures, q.created_at, q.run_at, q.expires_at,
           NULL::timestamptz AS completed_at, q.parent_id, q.root_id, q.batch_id,
           q.suspend_reason AS last_error, q.content_type, q.payload,
           COALESCE(q.headers, '{}'::jsonb) AS headers,
           COALESCE(q.system_meta, '{}'::jsonb) AS system_meta
    FROM varde.run_queue q
    JOIN varde.topic tp ON tp.id = q.topic_id
    WHERE q.task_id = :task::bigint
    UNION ALL
    SELECT o.task_id, tp.name AS topic, o.identifier::text AS identifier,
           (ARRAY['succeeded', 'cancelled', 'expired', 'discarded', 'filtered', 'dead_letter'])[o.outcome] AS state,
           NULL::int AS priority, o.claims, o.failures, o.created_at, NULL::timestamptz AS run_at,
           NULL::timestamptz AS expires_at, o.completed_at, o.parent_id, o.root_id, o.batch_id,
           o.last_error, o.content_type, o.payload,
           COALESCE(o.headers, '{}'::jsonb) AS headers,
           COALESCE(o.system_meta, '{}'::jsonb) AS system_meta
    FROM varde.task_outcome o
    JOIN varde.topic tp ON tp.id = o.topic_id
    WHERE o.task_id = :task::bigint AND o.outcome <> 0
) t
LIMIT 1
