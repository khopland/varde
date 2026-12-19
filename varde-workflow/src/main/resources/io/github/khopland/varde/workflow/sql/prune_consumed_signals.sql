DELETE FROM varde.workflow_signal
 WHERE run_id = ? AND consumed_at IS NOT NULL AND (dedup_key IS NULL OR consumed_at < ?)
