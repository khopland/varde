UPDATE varde.workflow_signal s
   SET consumed_at = NULL, consumed_generation = NULL, consumed_step_path = NULL
 WHERE s.run_id = ? AND s.consumed_generation = ?
   AND s.consumed_step_path IN (
       SELECT step_path FROM varde.workflow_event
        WHERE run_id = ? AND generation = ? AND ordinal >= ?
   )
