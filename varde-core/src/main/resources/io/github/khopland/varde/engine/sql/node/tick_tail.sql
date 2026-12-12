active AS (
    SELECT q.task_id, q.claims, q.cancel_requested_at IS NOT NULL AS cancel_requested
    FROM varde.run_queue q
    WHERE q.node_id = (SELECT r.id FROM renew r)
      AND q.state = 1
)
SELECT (SELECT r.id FROM renew r) IS NOT NULL AS alive, clk.ts, a.task_id, a.claims, a.cancel_requested
FROM clk
LEFT JOIN active a ON true
