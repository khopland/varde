UPDATE varde.node
SET expires_at = expires_at + :by_ms::bigint * interval '1 millisecond'
WHERE id = :node::bigint AND stopped_at IS NULL
