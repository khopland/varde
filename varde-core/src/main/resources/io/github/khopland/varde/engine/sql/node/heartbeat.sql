UPDATE varde.node n
SET heartbeat_at = :clock, expires_at = :clock + interval '1 millisecond' * :lease_ms::bigint, progress = :progress::jsonb
WHERE n.id = :node::bigint AND n.stopped_at IS NULL AND n.expires_at > :clock
RETURNING pg_postmaster_start_time() AS server_started, clock_timestamp() AS server_time
