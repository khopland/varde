SELECT generation, branch_path, seq, kind, name, status, attempt, value_type, content_type,
       COALESCE(octet_length(payload), 0) AS payload_bytes,
       error_json->>'type' AS error_type, error_json->>'message' AS error_message,
       error_json->>'stackTrace' AS error_stack,
       duration_ms, created_at
  FROM varde.flow_event
 WHERE run_id = ? AND generation = ?
 ORDER BY branch_path ASC, seq ASC
 LIMIT ?
