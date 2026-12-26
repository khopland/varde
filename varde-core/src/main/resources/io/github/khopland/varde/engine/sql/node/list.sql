SELECT n.id, n.name, n.started_at, n.heartbeat_at, n.expires_at, n.stopped_at, n.stopped_at IS NULL AND n.expires_at > :clock AS live,
       ARRAY(SELECT t.name FROM varde.topic t WHERE t.id = ANY (n.topics) ORDER BY t.name) AS topics
FROM varde.node n
ORDER BY n.started_at DESC, n.id DESC
LIMIT :limit::int
