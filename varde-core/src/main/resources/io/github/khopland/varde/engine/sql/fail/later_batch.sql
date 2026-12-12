WITH ctx AS (
    SELECT (now() + (?::bigint * interval '1 microsecond')) AS ts_now
),
locked AS MATERIALIZED (
    SELECT q.ctid AS tid, u.delay_us
    FROM unnest(?::bigint[], ?::int4[], ?::bigint[]) AS u(id, claims, delay_us)
    JOIN varde.run_queue q ON q.task_id = u.id AND q.claims = u.claims
    WHERE q.node_id = ?
      AND q.state   = 1
    ORDER BY q.task_id ASC
    FOR UPDATE OF q
)
UPDATE varde.run_queue q
SET state            = CASE WHEN q.cancel_requested_at IS NOT NULL OR l.delay_us <= 0 THEN 0 ELSE 2 END,
    node_id          = NULL,
    run_at           = CASE WHEN q.cancel_requested_at IS NOT NULL THEN ctx.ts_now
                            ELSE ctx.ts_now + (GREATEST(l.delay_us, 0) * interval '1 microsecond') END,
    progress         = NULL,
    progress_message = NULL,
    progress_at      = NULL
FROM ctx, locked l
WHERE q.ctid = l.tid
