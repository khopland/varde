SELECT status, output_content_type, output_payload, cancel_reason, parent_run_id,
       error_json->>'type' AS error_type, error_json->>'message' AS error_message,
       error_json->>'stackTrace' AS error_stack
  FROM varde.workflow_run
 WHERE id = ?
