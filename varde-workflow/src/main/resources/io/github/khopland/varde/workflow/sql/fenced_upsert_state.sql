WITH f AS (
    UPDATE varde.workflow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
)
INSERT INTO varde.workflow_state (run_id, state_key, content_type, payload, updated_at)
SELECT f.id, ?, ?, ?, ? FROM f
ON CONFLICT (run_id, state_key) DO UPDATE
   SET content_type = EXCLUDED.content_type,
       payload = EXCLUDED.payload,
       updated_at = EXCLUDED.updated_at
RETURNING run_id
