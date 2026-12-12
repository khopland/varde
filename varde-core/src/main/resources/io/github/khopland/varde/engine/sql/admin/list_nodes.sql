SELECT id, name, started_at, heartbeat_at, expires_at, stopped_at,
       (stopped_at IS NULL AND expires_at > ?) AS alive
FROM varde.node
ORDER BY id DESC
LIMIT 200
