WITH clk AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')) AS ts
),
stop_node AS (
    UPDATE varde.node
    SET stopped_at = COALESCE(stopped_at, clk.ts),
        expires_at = LEAST(expires_at, clk.ts)
    FROM clk
    WHERE id = ?
)
UPDATE varde.run_queue
SET state            = 0,
    node_id          = NULL,
    progress         = NULL,
    progress_message = NULL,
    progress_at      = NULL
WHERE node_id = ? AND state = 1
