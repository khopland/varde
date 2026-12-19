WITH f AS (
    UPDATE varde.flow_run
       SET status = 2, failed_activations = 0, error_json = COALESCE(?::jsonb, error_json), updated_at = ?
     WHERE id = ? AND activation = ?
    RETURNING id
)
INSERT INTO varde.flow_event
    (run_id, generation, branch_path, seq, kind, name, status, attempt, value_type, content_type, payload,
     error_json, duration_ms, created_at)
SELECT f.id, ?, 'comp', 0, ?, 'forward-error', 1, 1, NULL, ?, ?, ?::jsonb, 0, ?
  FROM f
ON CONFLICT (run_id, generation, branch_path, seq) DO UPDATE
   SET error_json = EXCLUDED.error_json, created_at = EXCLUDED.created_at
