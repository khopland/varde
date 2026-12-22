UPDATE varde.node n
SET stopped_at = COALESCE(n.stopped_at, :clock), expires_at = LEAST(n.expires_at, :clock)
WHERE n.id = :node::bigint
