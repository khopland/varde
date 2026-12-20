DELETE FROM varde.workflow_event
 WHERE run_id = ? AND kind = 12 AND consumed_at IS NOT NULL
   AND (dedup_key IS NULL OR consumed_at < ?)
