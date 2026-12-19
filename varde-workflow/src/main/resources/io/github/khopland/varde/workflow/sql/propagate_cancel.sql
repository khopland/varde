WITH RECURSIVE descendants AS (
    SELECT id FROM varde.workflow_run
     WHERE parent_run_id = ? AND on_parent_cancel = 0 AND status IN {{open_statuses}}
    UNION ALL
    SELECT c.id FROM varde.workflow_run c
      JOIN descendants d ON c.parent_run_id = d.id
     WHERE c.on_parent_cancel = 0 AND c.status IN {{open_statuses}}
)
UPDATE varde.workflow_run r
   SET cancel_requested = true,
       status = CASE WHEN r.status = 8 THEN 2 ELSE r.status END,
       failed_activations = CASE WHEN r.status = 8 THEN 0 ELSE r.failed_activations END,
       cancel_reason = COALESCE(r.cancel_reason, ?),
       updated_at = ?
  FROM descendants d
 WHERE r.id = d.id AND r.status IN {{open_statuses}}
RETURNING r.id, r.workflow_name, r.business_key
