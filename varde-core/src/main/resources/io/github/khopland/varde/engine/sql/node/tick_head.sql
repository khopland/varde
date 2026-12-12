WITH clk AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
),
renew AS (
    UPDATE varde.node n
    SET heartbeat_at = clk.ts,
        expires_at   = clk.ts + (?::bigint * interval '1 millisecond')
    FROM clk
    WHERE n.id = ?
      AND n.stopped_at IS NULL
      AND n.expires_at > clk.ts
    RETURNING n.id
),
