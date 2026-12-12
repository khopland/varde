WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
)
UPDATE varde.run_queue q
SET state               = CASE WHEN u.delay_us <= 0 THEN 0 ELSE 2 END,
    node_id             = NULL,
    run_at              = ctx.ts_now + (GREATEST(u.delay_us, 0) * interval '1 microsecond'),
    cancel_requested_at = NULL,
    progress            = NULL,
    progress_message    = NULL,
    progress_at         = NULL
FROM ctx, unnest(?::bigint[], ?::int4[], ?::bigint[]) AS u(id, claims, delay_us)
WHERE q.task_id = u.id
  AND q.claims  = u.claims
  AND q.node_id = ?
  AND q.state   = 1
