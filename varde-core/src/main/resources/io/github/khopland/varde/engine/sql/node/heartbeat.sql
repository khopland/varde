UPDATE varde.node n
SET heartbeat_at = :clock, expires_at = :clock + interval '1 millisecond' * :lease_ms::bigint
WHERE n.id = :node::bigint AND n.stopped_at IS NULL AND n.expires_at > :clock
