UPDATE varde.workflow_event
   SET consumed_at = ?, consumed_generation = ?, consumed_step_path = ?
 WHERE step_path = 'signal:' || ?::text AND run_id = ? AND generation = -1 AND kind = 12 AND consumed_at IS NULL
