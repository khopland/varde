WITH f AS (
    UPDATE varde.workflow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
)
INSERT INTO varde.workflow_event
    (run_id, generation, step_path, ordinal, kind, name, status, attempt,
     value_type, content_type, payload, slots_json, error_json, duration_ms, created_at)
SELECT f.id, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, ?::jsonb, ?, ?
  FROM f
ON CONFLICT (run_id, generation, step_path) DO UPDATE
   SET status = EXCLUDED.status,
       attempt = EXCLUDED.attempt,
       value_type = EXCLUDED.value_type,
       content_type = EXCLUDED.content_type,
       payload = EXCLUDED.payload,
       slots_json = EXCLUDED.slots_json,
       error_json = EXCLUDED.error_json,
       duration_ms = EXCLUDED.duration_ms,
       created_at = EXCLUDED.created_at
