WITH clk AS (
    SELECT (clock_timestamp() + (?::bigint * interval '1 microsecond')
            - (?::bigint * interval '1 millisecond')) AS cutoff
),
doomed AS (
    SELECT n.id
    FROM varde.node n, clk
    WHERE COALESCE(n.stopped_at, n.expires_at) < clk.cutoff
      AND NOT EXISTS (
          SELECT 1 FROM varde.run_queue q WHERE q.node_id = n.id AND q.state = 1
      )
    ORDER BY n.id
    LIMIT ?
    FOR UPDATE OF n SKIP LOCKED
)
DELETE FROM varde.node n
USING doomed d
WHERE n.id = d.id
