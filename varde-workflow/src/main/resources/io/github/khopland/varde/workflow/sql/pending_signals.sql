SELECT id, signal_name, content_type, payload
  FROM varde.workflow_signal
 WHERE run_id = ? AND consumed_at IS NULL AND signal_name = ANY (?) AND id > ?
 ORDER BY id
 LIMIT ?
