INSERT INTO varde.workflow_run
    (id, workflow_name, business_key, uniqueness_mode, unique_window_ms, status, workflow_version,
     parent_run_id, parent_step_path, on_parent_cancel,
     input_content_type, input_payload, created_at, updated_at)
VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT DO NOTHING
