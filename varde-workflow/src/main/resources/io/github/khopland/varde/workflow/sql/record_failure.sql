UPDATE varde.workflow_run
   SET failed_activations = failed_activations + ?, error_json = ?::jsonb, updated_at = ?
 WHERE id = ? AND activation = ?
RETURNING failed_activations
