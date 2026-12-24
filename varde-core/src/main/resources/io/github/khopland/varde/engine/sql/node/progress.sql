-- What these tasks last said about their progress, as the heartbeat of the node that runs them sent it
SELECT q.task_id, (p.entry ->> 'p')::int AS percent, p.entry ->> 'd' AS detail, (p.entry ->> 't')::bigint AS reported_ms
FROM varde.run_queue q
JOIN varde.node n ON n.id = q.node_id
CROSS JOIN LATERAL (SELECT n.progress -> q.task_id::text AS entry) p
WHERE q.task_id = ANY (:ids::bigint[]) AND n.progress IS NOT NULL AND (p.entry ->> 'c')::int = q.claims
