UPDATE varde.flow_signal
   SET consumed_at = ?, consumed_generation = ?, consumed_branch_path = ?, consumed_seq = ?
 WHERE id = ? AND run_id = ? AND consumed_at IS NULL
