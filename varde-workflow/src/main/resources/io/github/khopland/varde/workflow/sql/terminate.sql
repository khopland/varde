WITH ended AS (
    UPDATE varde.workflow_run
       SET status = 6,
           activation = activation + 1,
           cancel_requested = true,
           cancel_reason = COALESCE(?, cancel_reason),
           finished_at = ?,
           updated_at = ?,
           expires_at = ?,
           unique_until = CASE WHEN uniqueness_mode = 2
                               THEN ?::timestamptz + unique_window_ms * interval '1 millisecond' END
     WHERE id = ? AND status IN {{open_statuses}}
    RETURNING id, parent_run_id
)
SELECT pg_notify(?, e.id::text), p.id AS parent_id, p.workflow_name AS parent_workflow, p.status AS parent_status
  FROM ended e
  LEFT JOIN varde.workflow_run p ON p.id = e.parent_run_id
