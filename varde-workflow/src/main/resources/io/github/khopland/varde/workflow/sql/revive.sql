UPDATE varde.workflow_run
   SET status = ?, failed_activations = 0, error_json = NULL, updated_at = ?
 WHERE id = ? AND status = ?
