INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at)
VALUES (:name::text, :clock, :clock, :clock + interval '1 millisecond' * :lease_ms::bigint)
RETURNING id
