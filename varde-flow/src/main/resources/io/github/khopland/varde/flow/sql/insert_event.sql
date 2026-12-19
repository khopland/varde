INSERT INTO varde.flow_event
    (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
     error_json, duration_ms, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?::jsonb, ?, ?)
