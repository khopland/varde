-- Ends the lease of a node whose process is known to be gone
UPDATE varde.node n
SET stopped_at = :clock, expires_at = LEAST(n.expires_at, :clock)
WHERE n.id = :node::bigint AND n.name = :name::text AND n.started_at = :started_at::timestamptz AND n.stopped_at IS NULL
RETURNING n.id
