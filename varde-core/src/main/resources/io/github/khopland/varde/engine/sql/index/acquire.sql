INSERT INTO varde.maintenance_lock AS m (name, node_id, started_at, finished_at)
VALUES (?, ?, now(), NULL)
ON CONFLICT (name) DO UPDATE
   SET node_id = EXCLUDED.node_id, started_at = now(), finished_at = NULL
 WHERE (m.finished_at IS NOT NULL AND m.finished_at <= now() - (?::bigint * interval '1 millisecond'))
    OR m.started_at < now() - (?::bigint * interval '1 millisecond')
RETURNING m.started_at
