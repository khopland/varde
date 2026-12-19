SELECT id, signal_name, dedup_key, content_type,
       COALESCE(octet_length(payload), 0) AS payload_bytes,
       received_at, consumed_at, consumed_step_path
  FROM varde.workflow_signal
 WHERE run_id = ?
 ORDER BY id ASC
 LIMIT ?
