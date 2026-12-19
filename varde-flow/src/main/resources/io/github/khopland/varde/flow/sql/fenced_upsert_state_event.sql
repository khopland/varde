WITH f AS (
    UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
),
st AS (
    INSERT INTO varde.flow_state (run_id, state_key, content_type, payload, updated_at)
    SELECT f.id, ?, ?, ?, ? FROM f
    ON CONFLICT (run_id, state_key) DO UPDATE
       SET content_type = EXCLUDED.content_type,
           payload = EXCLUDED.payload,
           updated_at = EXCLUDED.updated_at
)
INSERT INTO varde.flow_event
    (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
     error_json, duration_ms, created_at)
SELECT f.id, ?, ?, ?, ?, ?, 0, 1, NULL, ?, ?, NULL::jsonb, 0, ?
  FROM f
