SELECT (e ->> 'attempt')::int AS attempt, (e ->> 'at')::timestamptz AS failed_at, n.name AS node, (e ->> 'kind')::smallint AS kind,
       e ->> 'error' AS error, e ->> 'trace' AS trace, e -> 'logs' AS logs
FROM (
    SELECT q.errors FROM varde.run_queue q WHERE q.task_id = :task::bigint
    UNION ALL
    SELECT o.errors FROM varde.task_outcome o WHERE o.task_id = :task::bigint
) x
CROSS JOIN LATERAL jsonb_array_elements(x.errors) WITH ORDINALITY a(e, position)
LEFT JOIN varde.node n ON n.id = (e ->> 'node')::bigint
ORDER BY a.position DESC
