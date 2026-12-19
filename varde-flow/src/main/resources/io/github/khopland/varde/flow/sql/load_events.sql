SELECT branch_path, seq, kind, name, status, value_type, content_type, payload,
       error_json->>'type' AS error_type, error_json->>'message' AS error_message,
       error_json->>'stackTrace' AS error_stack
  FROM varde.flow_event
 WHERE run_id = ? AND generation = ?
 ORDER BY branch_path, seq
