WITH finished AS (
    UPDATE varde.workflow_run
       SET status = ?, output_content_type = ?, output_payload = ?, error_json = ?::jsonb,
           finished_at = ?, updated_at = ?, expires_at = ?,
           unique_until = CASE WHEN uniqueness_mode = 2
                               THEN ?::timestamptz + unique_window_ms * interval '1 millisecond' END
     WHERE id = ? AND activation = ?
    RETURNING id, parent_run_id
)
SELECT pg_notify(?, f.id::text), p.id AS parent_id, p.workflow_name AS parent_workflow, p.status AS parent_status
  FROM finished f
  LEFT JOIN varde.workflow_run p ON p.id = f.parent_run_id
