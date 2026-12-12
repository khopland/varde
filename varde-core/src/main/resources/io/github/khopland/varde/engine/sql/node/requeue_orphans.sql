UPDATE varde.run_queue q
SET state            = 0,
    node_id          = NULL,
    lease_requeues   = q.lease_requeues + 1,
    progress         = NULL,
    progress_message = NULL,
    progress_at      = NULL
FROM unnest(?::bigint[], ?::int4[]) AS u(id, claims)
WHERE q.task_id = u.id
  AND q.claims  = u.claims
  AND q.node_id = ?
  AND q.state   = 1
