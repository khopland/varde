WITH clk AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
)
INSERT INTO varde.node (name, started_at, heartbeat_at, expires_at)
SELECT ?, clk.ts, clk.ts, clk.ts + (?::bigint * interval '1 millisecond')
FROM clk
RETURNING id
