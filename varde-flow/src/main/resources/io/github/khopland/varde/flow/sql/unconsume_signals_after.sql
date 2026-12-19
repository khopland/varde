UPDATE varde.flow_signal
   SET consumed_at = NULL, consumed_generation = NULL, consumed_branch_path = NULL, consumed_seq = NULL
 WHERE run_id = ? AND consumed_generation = ?
   AND CASE WHEN consumed_branch_path = '' THEN consumed_seq > ?
            ELSE split_part(consumed_branch_path, '/', 1)::integer > ? END
