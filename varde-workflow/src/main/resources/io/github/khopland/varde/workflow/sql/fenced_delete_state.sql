UPDATE varde.workflow_run
   SET updated_at = ?,
       failed_activations = 0,
       state_json = CASE
           WHEN state_json IS NULL THEN NULL
           ELSE NULLIF(state_json - ?::text, '{}'::jsonb)
       END
 WHERE id = ? AND activation = ?
RETURNING id
