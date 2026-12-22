SELECT n.id, n.name, n.started_at, n.heartbeat_at, n.expires_at, n.stopped_at, n.stopped_at IS NULL AND n.expires_at > :clock AS live
FROM varde.node n
ORDER BY n.id DESC
LIMIT :limit::int
