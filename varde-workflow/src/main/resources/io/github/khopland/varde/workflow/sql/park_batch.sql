UPDATE varde.workflow_run r
   SET status = 1, updated_at = ?
  FROM unnest(?::uuid[], ?::bigint[]) AS b(run_id, activation)
 WHERE r.id = b.run_id AND r.activation = b.activation
RETURNING r.id
