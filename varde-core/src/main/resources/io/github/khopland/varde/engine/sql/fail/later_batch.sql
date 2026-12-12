WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
)
UPDATE varde.run_queue q
SET state            = CASE WHEN q.cancel_requested_at IS NOT NULL OR u.delay_us <= 0 THEN 0 ELSE 2 END,
    node_id          = NULL,
    run_at           = CASE WHEN q.cancel_requested_at IS NOT NULL THEN ctx.ts_now
                            ELSE ctx.ts_now + (GREATEST(u.delay_us, 0) * interval '1 microsecond') END,
    progress         = NULL,
    progress_message = NULL,
    progress_at      = NULL
FROM ctx, unnest(?::bigint[], ?::int4[], ?::bigint[]) AS u(id, claims, delay_us)
WHERE q.task_id = u.id
  AND q.claims  = u.claims
  AND q.node_id = ?
  AND q.state   = 1
