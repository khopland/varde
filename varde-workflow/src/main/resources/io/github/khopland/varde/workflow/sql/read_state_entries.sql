SELECT state_key, content_type, COALESCE(octet_length(payload), 0) AS payload_bytes, updated_at
  FROM varde.workflow_state
 WHERE run_id = ?
 ORDER BY state_key ASC
 LIMIT ?
