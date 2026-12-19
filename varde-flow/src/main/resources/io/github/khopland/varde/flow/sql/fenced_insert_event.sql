WITH f AS (
    UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
)
INSERT INTO varde.flow_event
    (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
     error_json, duration_ms, created_at)
SELECT f.id, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?::jsonb, ?, ?
  FROM f
