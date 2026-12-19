UPDATE varde.workflow_run
   SET status = 2, failed_activations = 0, error_json = COALESCE(?::jsonb, error_json), updated_at = ?
 WHERE id = ? AND activation = ?
