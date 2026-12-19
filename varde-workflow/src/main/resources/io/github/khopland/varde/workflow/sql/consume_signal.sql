UPDATE varde.workflow_signal
   SET consumed_at = ?, consumed_generation = ?, consumed_step_path = ?
 WHERE id = ? AND run_id = ? AND consumed_at IS NULL
