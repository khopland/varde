WITH f AS (
    UPDATE varde.workflow_run SET updated_at = ?, failed_activations = 0
     WHERE id = ? AND activation = ?
    RETURNING id
),
d AS (
    DELETE FROM varde.workflow_state s
     USING f
     WHERE s.run_id = f.id AND s.state_key = ?
)
SELECT id FROM f
