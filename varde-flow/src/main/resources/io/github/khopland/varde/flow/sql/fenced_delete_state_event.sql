WITH f AS (
    UPDATE varde.flow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
),
st AS (
    DELETE FROM varde.flow_state s
     USING f
     WHERE s.run_id = f.id AND s.state_key = ?
)
INSERT INTO varde.flow_event
    (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
     error_json, duration_ms, created_at)
SELECT f.id, ?, ?, ?, ?, ?, 0, 1, NULL, ?, ?, NULL::jsonb, 0, ?
  FROM f
