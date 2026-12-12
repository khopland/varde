UPDATE varde.run_queue q
SET state               = r.next_state,
    node_id             = NULL,
    failures            = r.new_failures,
    first_failed_at     = r.first_failed_at,
    run_at              = r.next_run,
    cancel_requested_at = NULL,
    progress            = NULL,
    progress_message    = NULL,
    progress_at         = NULL
FROM unnest(?::bigint[], ?::int2[], ?::int4[], ?::timestamptz[], ?::timestamptz[])
     AS r(id, next_state, new_failures, first_failed_at, next_run)
WHERE q.task_id = r.id
