prog AS (
    UPDATE varde.run_queue q
    SET progress         = u.pct,
        progress_message = u.msg,
        progress_at      = (SELECT c.ts FROM clk c)
    FROM unnest(?::bigint[], ?::int4[], ?::int2[], ?::text[]) AS u(id, claims, pct, msg)
    WHERE q.task_id = u.id
      AND q.claims  = u.claims
      AND q.node_id = (SELECT r.id FROM renew r)
      AND q.state   = 1
),
