WITH ts AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS tx_now
)
SELECT
    q.task_id,
    q.failures,
    q.first_failed_at,
    (q.cancel_requested_at IS NOT NULL) AS cancel_requested,
    t.retry_initial_ms,
    t.retry_multiplier,
    t.retry_max_ms,
    t.retry_jitter,
    t.retry_max_attempts,
    t.retry_budget_ms,
    ts.tx_now,
    q.topic_id
FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
JOIN varde.run_queue q
  ON q.task_id = u.id
 AND q.claims  = u.claims
 AND q.node_id = ?
 AND q.state   = 1
JOIN varde.topic t ON t.id = q.topic_id
CROSS JOIN ts
ORDER BY q.task_id ASC
FOR UPDATE OF q
