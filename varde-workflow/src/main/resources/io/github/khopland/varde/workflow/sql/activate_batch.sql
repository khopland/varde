UPDATE varde.workflow_run
   SET activation = activation + 1,
       status = CASE WHEN status = 2 THEN 2 ELSE 0 END,
       updated_at = ?
 WHERE id = ANY(?) AND workflow_name = ? AND status IN (0, 1, 2, 7)
RETURNING id, activation, generation, status, workflow_version, business_key, cancel_requested, cancel_reason,
          input_content_type, input_payload,
          error_json->>'type' AS error_type, error_json->>'message' AS error_message,
          error_json->>'stackTrace' AS error_stack
