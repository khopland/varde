UPDATE varde.workflow_event s
   SET consumed_at = NULL, consumed_generation = NULL, consumed_step_path = NULL
 WHERE s.run_id = ? AND s.kind = 12 AND s.consumed_generation = ?
   AND s.consumed_step_path IN (
       SELECT e.step_path FROM varde.workflow_event e
        WHERE e.run_id = ? AND e.generation = ? AND e.ordinal >= ?
   )
