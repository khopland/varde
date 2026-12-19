id, workflow_name, business_key, status, activation, generation, workflow_version,
parent_run_id, parent_branch_path, parent_seq, cancel_requested, cancel_reason,
failed_activations,
error_json->>'type' AS error_type, error_json->>'message' AS error_message,
error_json->>'stackTrace' AS error_stack,
created_at, updated_at, finished_at, expires_at
