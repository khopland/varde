-- The id is random, because a sequence goes back in a failover that loses its last commits, and would give this node the id of
-- one that lives on
INSERT INTO varde.node AS n (id, name, topics, started_at, heartbeat_at, expires_at)
OVERRIDING SYSTEM VALUE
VALUES (1 + floor(random() * 2147483646)::bigint, :name::text, :topics::int[], :clock, :clock,
        :clock + interval '1 millisecond' * :lease_ms::bigint)
RETURNING n.id, pg_postmaster_start_time() AS server_started, clock_timestamp() AS server_time,
          NOT EXISTS (SELECT 1 FROM varde.node other
                      WHERE other.stopped_at IS NULL AND other.expires_at > :clock AND other.id < n.id) AS leader
