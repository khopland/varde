UPDATE varde.workflow_run
   SET cancel_requested = true,
       status = CASE WHEN status = 8 THEN 2 ELSE status END,
       failed_activations = CASE WHEN status = 8 THEN 0 ELSE failed_activations END,
       cancel_reason = COALESCE(cancel_reason, ?),
       updated_at = ?
 WHERE id = ? AND status IN {{open_statuses}}
