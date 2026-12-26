-- The id is random, because a sequence goes back in a failover that loses its last commits, and would give this node the id of
-- one that lives on
INSERT INTO varde.node (id, name, topics, started_at, heartbeat_at, expires_at)
OVERRIDING SYSTEM VALUE
VALUES (1 + floor(random() * 2147483646)::bigint, :name::text, :topics::int[], :clock, :clock,
        :clock + interval '1 millisecond' * :lease_ms::bigint)
RETURNING id, pg_postmaster_start_time() AS server_started, clock_timestamp() AS server_time, started_at
