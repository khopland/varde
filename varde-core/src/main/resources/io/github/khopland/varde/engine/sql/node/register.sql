INSERT INTO varde.node (name, topics, started_at, heartbeat_at, expires_at)
VALUES (:name::text, :topics::int[], :clock, :clock, :clock + interval '1 millisecond' * :lease_ms::bigint)
RETURNING id, pg_postmaster_start_time() AS server_started, clock_timestamp() AS server_time, started_at
